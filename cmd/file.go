package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"runtime/debug"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/schollz/progressbar/v3"
	"github.com/spf13/cobra"
	"github.com/zzenonn/zstore/internal/config"
	"github.com/zzenonn/zstore/internal/domain"
	"github.com/zzenonn/zstore/internal/repository/objectstore"
	"github.com/zzenonn/zstore/internal/service"
)

// defaultBlockSize is the fixed stripe block size for every upload (1
// MiB): the unit of encoding and memory. Recorded in each object's
// metadata and read from there on download, so it is never a download
// flag either.
const defaultBlockSize = 1 << 20

// cleanupWaitTimeout bounds how long the CLI waits for a failed upload's
// best-effort shard cleanup to finish before giving up on it (the cleanup
// itself keeps running in the background with its own, matching time
// budget - see service.cleanupTimeout).
const cleanupWaitTimeout = 60 * time.Second

var quiet bool

// progressCloser is the subset of *progressbar.ProgressBar's API this
// file needs: it satisfies io.Writer (so it can be passed straight as
// UploadParams.Progress / DownloadFile's progress parameter), Finish to
// print the bar's final line on success, and Exit to stop it in place -
// without filling it to 100% - on failure.
type progressCloser interface {
	io.Writer
	Finish() error
	Exit() error
}

// newProgressBar returns a single whole-file progress bar for size bytes
// (-1 if unknown), writing to stderr, or a true nil interface if quiet -
// in which case the caller's Progress/progress hook is a no-op. Callers
// must call Finish() on success or Exit() on failure themselves when the
// result is non-nil - never deferred, since the outcome isn't known yet
// at creation time and a deferred call would not run across an
// os.Exit anyway. The returned renderer is gated (see gatedProgress): it
// never displays completion on its own, no matter how many bytes it
// receives, until the caller calls Finish.
func newProgressBar(size int64, quiet bool, description string) progressCloser {
	if quiet {
		return nil
	}
	return newGatedProgress(progressbar.DefaultBytes(size, description), size)
}

// newProgressBarFn is newProgressBar through an indirection every
// transfer helper below calls instead of the function directly, so a
// test can substitute a recording progressCloser and assert exactly
// when Finish/Exit are called, independent of the real renderer's
// text output.
var newProgressBarFn = newProgressBar

// gatedProgress wraps a real progress renderer (bar) with a display
// ceiling: however many bytes Write receives, the renderer's own
// current-byte count never advances past 99% of the known total, so
// its displayed percentage cannot round up to 100% before Finish is
// called - merely reserving one byte is not enough, since percentage
// rounding can still round a near-full numerator up to 100% for any
// total above about 100 bytes. Finish and Exit are forwarded directly
// to the renderer (bypassing the cap), so a successful Finish can
// still show the renderer's own true 100% completion, while Exit never
// does. Reset and ChangeMax64, if the renderer supports them, are
// forwarded too, preserving their existing behavior (a retry's byte
// count starting back at zero against the same total; an initially
// unknown total becoming known). An unknown total (<= 0) has no
// percentage to cap in the first place, so every byte is forwarded
// directly - "Unknown totals remain byte counters."
//
// Every method takes the same mutex, so a raw download's concurrent
// WriterAt-driven Write calls (see progressWriterAt) cannot race each
// other or the renderer itself.
type gatedProgress struct {
	mu    sync.Mutex
	bar   progressCloser
	total int64 // <= 0 means unknown
	shown int64 // bytes already forwarded to bar.Write
}

func newGatedProgress(bar progressCloser, total int64) *gatedProgress {
	return &gatedProgress{bar: bar, total: total}
}

// displayCapLocked returns the most bytes gatedProgress will ever
// forward to bar before Finish, or -1 if the total is unknown. The
// cap (floor(total*99/100)) keeps the true ratio shown/total at or
// below 0.99 as an exact value, not merely a rounded one, so no
// rounding rule applied by the renderer can push the displayed
// percentage to 100.
func (g *gatedProgress) displayCapLocked() int64 {
	if g.total <= 0 {
		return -1
	}
	return g.total * 99 / 100
}

func (g *gatedProgress) Write(p []byte) (int, error) {
	g.mu.Lock()
	defer g.mu.Unlock()

	n := len(p)
	limit := g.displayCapLocked()
	if limit < 0 {
		if _, err := g.bar.Write(p); err != nil {
			return 0, err
		}
		g.shown += int64(n)
		return n, nil
	}

	if allowed := limit - g.shown; allowed > 0 {
		forward := int64(n)
		if forward > allowed {
			forward = allowed
		}
		if _, err := g.bar.Write(p[:forward]); err != nil {
			return 0, err
		}
		g.shown += forward
	}
	return n, nil
}

func (g *gatedProgress) Reset() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.shown = 0
	if r, ok := g.bar.(interface{ Reset() }); ok {
		r.Reset()
	}
}

func (g *gatedProgress) ChangeMax64(total int64) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.total = total
	if cm, ok := g.bar.(interface{ ChangeMax64(int64) }); ok {
		cm.ChangeMax64(total)
	}
}

func (g *gatedProgress) Finish() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.bar.Finish()
}

func (g *gatedProgress) Exit() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.bar.Exit()
}

// parseZsURL parses a zs:// URL and returns the key
func parseZsURL(zsURL string) (string, error) {
	if !strings.HasPrefix(zsURL, "zs://") {
		return "", fmt.Errorf("URL must start with zs://")
	}
	return strings.TrimPrefix(zsURL, "zs://"), nil
}

// resolveUploadKey works out the destination key for uploadCmd: args[1],
// if given, parsed as a zs:// URL, or the source file's own base name
// otherwise. A destination that is empty (a bare "zs://", the bucket
// root) or ends in "/" stores the object under the source file's name,
// the same way upload-raw's s3://.../ and gs://.../ destinations do.
func resolveUploadKey(args []string, filePath string) (string, error) {
	if len(args) < 2 {
		return filepath.Base(filePath), nil
	}
	key, err := parseZsURL(args[1])
	if err != nil {
		return "", err
	}
	if key == "" || strings.HasSuffix(key, "/") {
		key = key + filepath.Base(filePath)
	}
	return key, nil
}

// listingPrefix maps a prefix parsed from a zs:// URL to what ListFiles
// must actually be queried with: a request for the bucket root ("")
// becomes domain.RootPrefix, the prefix a root-level object is actually
// stored under - DynamoDB's prefix hash key can never be stored as "".
func listingPrefix(parsed string) string {
	if parsed == "" {
		return domain.RootPrefix
	}
	return parsed
}

// parseS3URL parses an s3:// URL and returns the bucket and key
func parseS3URL(s3URL string) (string, string, error) {
	if !strings.HasPrefix(s3URL, "s3://") {
		return "", "", fmt.Errorf("URL must start with s3://")
	}
	path := strings.TrimPrefix(s3URL, "s3://")
	parts := strings.SplitN(path, "/", 2)
	if len(parts) < 2 {
		return parts[0], "", nil
	}
	return parts[0], parts[1], nil
}

// parseGCSURL parses a gs:// URL and returns the bucket and key
func parseGCSURL(gsURL string) (string, string, error) {
	if !strings.HasPrefix(gsURL, "gs://") {
		return "", "", fmt.Errorf("URL must start with gs://")
	}
	path := strings.TrimPrefix(gsURL, "gs://")
	parts := strings.SplitN(path, "/", 2)
	if len(parts) < 2 {
		return parts[0], "", nil
	}
	return parts[0], parts[1], nil
}

// applyMemoryLimit parses and sets the memory limit using runtime/debug.SetMemoryLimit.
// Returns an error if the memory limit format is invalid.
func applyMemoryLimit(memoryLimit string) error {
	if memoryLimit == "" {
		return nil
	}
	limitBytes, err := config.ParseSize(memoryLimit)
	if err != nil {
		return err
	}
	if limitBytes > 0 {
		debug.SetMemoryLimit(limitBytes)
	}
	return nil
}

var uploadCmd = &cobra.Command{
	Use:   "upload [file-path] [zs://bucket/prefix/object]",
	Short: "Upload a file with erasure coding (destination optional - uses filename if not specified)",
	Args:  cobra.RangeArgs(1, 2),
	Run: func(cmd *cobra.Command, args []string) {
		requireBuckets()
		filePath := args[0]

		key, err := resolveUploadKey(args, filePath)
		if err != nil {
			fmt.Fprintf(os.Stderr, "Error: %v\n", err)
			os.Exit(1)
		}

		file, err := os.Open(filePath)
		if err != nil {
			fmt.Fprintf(os.Stderr, "Error opening file: %v\n", err)
			os.Exit(1)
		}
		defer file.Close()

		dataShards, _ := cmd.Flags().GetInt("data-shards")
		parityShards, _ := cmd.Flags().GetInt("parity-shards")
		memoryLimit, _ := cmd.Flags().GetString("memory-limit")
		quiet, _ := cmd.Flags().GetBool("quiet")

		if err := applyMemoryLimit(memoryLimit); err != nil {
			fmt.Fprintf(os.Stderr, "Error setting memory limit: %v\n", err)
			os.Exit(1)
		}

		stat, err := file.Stat()
		if err != nil {
			fmt.Fprintf(os.Stderr, "Error stating file: %v\n", err)
			os.Exit(1)
		}

		if err := uploadFile(rootCtx, key, file, stat.Size(), service.UploadParams{
			DataShards:   dataShards,
			ParityShards: parityShards,
			BlockSize:    defaultBlockSize,
		}, quiet); err != nil {
			fmt.Fprintf(os.Stderr, "Error uploading file: %v\n", err)
			cleanupCtx, cancel := context.WithTimeout(context.Background(), cleanupWaitTimeout)
			defer cancel()
			if waitErr := fileService.WaitForCleanup(cleanupCtx); waitErr != nil {
				fmt.Fprintf(os.Stderr, "Cleanup of partially-uploaded shards did not finish within %s: %v\n", cleanupWaitTimeout, waitErr)
			}
			os.Exit(1)
		}
		fmt.Printf("File uploaded successfully: %s -> %s\n", filePath, key)
	},
}

// uploadFile runs UploadFile for key against src, driving a single
// whole-file progress bar (unless quiet): it finishes (fills to 100%)
// only if the upload actually succeeds, and exits in place - never
// reaching 100% - on any failure, including one left by an exhausted
// retry limit.
func uploadFile(ctx context.Context, key string, src *os.File, size int64, p service.UploadParams, quiet bool) error {
	bar := newProgressBarFn(size, quiet, "uploading")
	p.Progress = bar

	if err := fileService.UploadFile(ctx, key, src, p); err != nil {
		if bar != nil {
			bar.Exit()
		}
		return err
	}
	if bar != nil {
		bar.Finish()
	}
	return nil
}

// rawUploader is the subset of *service.RawFileService upload-raw
// needs, narrowed to a consumer-defined interface so runUploadRaw can
// be unit tested against a fake instead of a real S3/GCS backend.
type rawUploader interface {
	UploadToRepository(ctx context.Context, bucketName, key string, reader io.Reader, providerType objectstore.RepositoryType, region string, options objectstore.UploadOptions) error
}

// runUploadRaw implements upload-raw: it parses url and validates the
// required S3 region before ever opening filePath, resolves the
// destination key the same way resolveUploadKey does for the erasure-
// coded upload, then runs the transfer through the same success-
// gated progress lifecycle every other transfer helper uses (see
// newProgressBarFn) - Finish only after the backend upload succeeds,
// Exit without completion on any failure. It returns the resolved
// destination ("s3://bucket/key" or "gs://bucket/key") on success,
// and never calls os.Exit, so tests can call it directly.
func runUploadRaw(ctx context.Context, uploader rawUploader, filePath, url string, quiet bool, region string) (string, error) {
	var bucket, key string
	var err error
	scheme := "gs"
	providerType := objectstore.GCSType
	switch {
	case strings.HasPrefix(url, "s3://"):
		bucket, key, err = parseS3URL(url)
		scheme, providerType = "s3", objectstore.S3Type
	case strings.HasPrefix(url, "gs://"):
		bucket, key, err = parseGCSURL(url)
		region = ""
	default:
		return "", fmt.Errorf("URL must start with s3:// or gs://")
	}
	if err != nil {
		return "", err
	}
	if providerType == objectstore.S3Type && region == "" {
		return "", fmt.Errorf("--region flag is required for S3 operations")
	}

	// If key ends with / or is empty, append filename.
	if key == "" || strings.HasSuffix(key, "/") {
		key = key + filepath.Base(filePath)
	}

	file, err := os.Open(filePath)
	if err != nil {
		return "", fmt.Errorf("open %s: %w", filePath, err)
	}
	defer file.Close()
	stat, err := file.Stat()
	if err != nil {
		return "", fmt.Errorf("stat %s: %w", filePath, err)
	}

	// A regular file's stat size is a reliable remaining-byte count for
	// the still-unread reader about to be constructed below; any other
	// source (FIFO, device) keeps Size absent rather than claiming its
	// stat size is a trustworthy stream length.
	var options objectstore.UploadOptions
	if stat.Mode().IsRegular() {
		size := stat.Size()
		options.Size = &size
	}

	bar := newProgressBarFn(stat.Size(), quiet, "uploading")
	var src io.Reader = file
	if bar != nil {
		src = io.TeeReader(file, bar)
	}

	if err := uploader.UploadToRepository(ctx, bucket, key, src, providerType, region, options); err != nil {
		if bar != nil {
			bar.Exit()
		}
		return "", err
	}
	if bar != nil {
		bar.Finish()
	}
	return fmt.Sprintf("%s://%s/%s", scheme, bucket, key), nil
}

var uploadRawCmd = &cobra.Command{
	Use:   "upload-raw [file-path] [s3://bucket/object | gs://bucket/object]",
	Short: "Upload a file directly without erasure coding to S3 or GCS",
	Args:  cobra.RangeArgs(1, 2),
	Run: func(cmd *cobra.Command, args []string) {
		filePath := args[0]

		if len(args) < 2 {
			fmt.Fprintf(os.Stderr, "Error: destination URL is required (s3://bucket/key or gs://bucket/key)\n")
			os.Exit(1)
		}
		url := args[1]

		quiet, _ := cmd.Flags().GetBool("quiet")
		region, _ := cmd.Flags().GetString("region")

		dest, err := runUploadRaw(rootCtx, rawFileService, filePath, url, quiet, region)
		if err != nil {
			fmt.Fprintf(os.Stderr, "Error uploading file: %v\n", err)
			os.Exit(1)
		}
		fmt.Printf("File uploaded successfully: %s -> %s\n", filePath, dest)
	},
}

// defaultFileMode returns the mode a newly created regular file gets by
// default on this system: 0666 reduced by the process umask, the same
// mode os.Create gives a file (unlike os.CreateTemp, which always uses
// 0600 regardless of umask).
func defaultFileMode() os.FileMode {
	mask := syscall.Umask(0)
	syscall.Umask(mask)
	return os.FileMode(0666) &^ os.FileMode(mask)
}

// stageDownload is the shared staging/finalization helper behind both
// downloadToFile (erasure-coded, io.Writer) and download-raw
// (io.WriterAt): it validates outputPath's eligibility, writes to a
// fresh temporary file next to it (named "<base>.<random>.partial" via
// os.CreateTemp, so two concurrent downloads to the same outputPath
// never collide or clobber each other's partial file), and renames it
// to outputPath only after transfer, chmod, and sync all succeed.
// outputPath, if it already exists, must be a regular file; anything
// else - a pipe, a character device such as /dev/stdout, a symlink to
// one - fails clearly before the partial file is even created, so no
// existing output is ever truncated or otherwise disturbed by a
// request that was going to fail anyway. On any failure, including a
// chmod, sync, close, or rename error, the partial file is closed and
// removed and outputPath is left exactly as it was - except if the
// process is killed outright, which no rename-on-success scheme can
// prevent. Before the rename, the partial file (os.CreateTemp always
// creates it 0600) is chmod'd to the mode a new file would normally
// get (0666 &^ umask), or to outputPath's existing mode when
// overwriting - a rename can't carry a mode over from a different
// inode on its own.
func stageDownload(outputPath string, transfer func(f *os.File) error) (err error) {
	mode := defaultFileMode()
	if info, statErr := os.Stat(outputPath); statErr == nil {
		if !info.Mode().IsRegular() {
			return fmt.Errorf("output must be a regular file")
		}
		mode = info.Mode().Perm()
	} else if !os.IsNotExist(statErr) {
		return fmt.Errorf("stat %s: %w", outputPath, statErr)
	}

	dir := filepath.Dir(outputPath)
	base := filepath.Base(outputPath)
	outFile, err := os.CreateTemp(dir, base+".*.partial")
	if err != nil {
		return fmt.Errorf("create partial file next to %s: %w", outputPath, err)
	}
	partialPath := outFile.Name()
	defer func() {
		if err != nil {
			outFile.Close()
			os.Remove(partialPath)
		}
	}()

	if err = transfer(outFile); err != nil {
		return err
	}
	if err = outFile.Chmod(mode); err != nil {
		return fmt.Errorf("chmod %s: %w", partialPath, err)
	}
	if err = outFile.Sync(); err != nil {
		return fmt.Errorf("sync %s: %w", partialPath, err)
	}
	if err = outFile.Close(); err != nil {
		return fmt.Errorf("close %s: %w", partialPath, err)
	}
	if err = os.Rename(partialPath, outputPath); err != nil {
		return fmt.Errorf("rename %s to %s: %w", partialPath, outputPath, err)
	}
	return nil
}

// downloadToFile downloads key to outputPath via stageDownload. Unless
// quiet, a single whole-file progress bar tracks bytes written to the
// output; it starts as a byte-count spinner (its total isn't known
// here, without a second metadata lookup) and becomes a percentage
// once DownloadFile reads the object's metadata and sets it via
// ProgressTotal. The bar finishes (fills to 100%) only if staging as a
// whole succeeds - transfer, chmod, sync, close, and rename - and
// exits in place on any failure, so a stripe-unrecoverable,
// hash-mismatch, or finalization error is never followed by a bar
// reading 100%.
func downloadToFile(ctx context.Context, key, outputPath string, quiet bool) error {
	bar := newProgressBarFn(-1, quiet, "downloading")

	err := withDecodeTrace(ctx, func(ctx context.Context) error {
		return stageDownload(outputPath, func(f *os.File) error {
			return fileService.DownloadFile(ctx, key, f, bar)
		})
	})
	if err != nil {
		if bar != nil {
			bar.Exit()
		}
		return err
	}
	if bar != nil {
		bar.Finish()
	}
	return nil
}

var downloadCmd = &cobra.Command{
	Use:   "download [zs://bucket/prefix/object] [output-path]",
	Short: "Download a file with erasure coding reconstruction",
	Args:  cobra.ExactArgs(2),
	Run: func(cmd *cobra.Command, args []string) {
		requireBuckets()
		zsURL, outputPath := args[0], args[1]

		// Parse zs:// URL to extract key
		key, err := parseZsURL(zsURL)
		if err != nil {
			fmt.Fprintf(os.Stderr, "Error: %v\n", err)
			os.Exit(1)
		}

		memoryLimit, _ := cmd.Flags().GetString("memory-limit")
		quiet, _ := cmd.Flags().GetBool("quiet")
		if err := applyMemoryLimit(memoryLimit); err != nil {
			fmt.Fprintf(os.Stderr, "Error setting memory limit: %v\n", err)
			os.Exit(1)
		}

		// If output path is a directory, use the filename from the key
		if stat, err := os.Stat(outputPath); err == nil && stat.IsDir() {
			fileName := path.Base(key)
			outputPath = filepath.Join(outputPath, fileName)
		}

		// Create output directory if it doesn't exist
		if err := os.MkdirAll(filepath.Dir(outputPath), 0755); err != nil {
			fmt.Fprintf(os.Stderr, "Error creating output directory: %v\n", err)
			os.Exit(1)
		}

		if err := downloadToFile(rootCtx, key, outputPath, quiet); err != nil {
			fmt.Fprintf(os.Stderr, "Error downloading file: %v\n", err)
			os.Exit(1)
		}

		fmt.Printf("File downloaded successfully: %s -> %s\n", key, outputPath)
	},
}

// rawDownloader is the subset of *service.RawFileService download-raw
// needs, narrowed to a consumer-defined interface so runDownloadRaw
// can be unit tested against a fake instead of a real S3/GCS backend.
type rawDownloader interface {
	DownloadFromRepository(ctx context.Context, bucketName, key string, dest io.WriterAt, providerType objectstore.RepositoryType, region string) error
}

// runDownloadRaw implements download-raw: it parses rawURL and
// validates the required S3 region before outputPath is resolved or
// touched at all, then stages the download through stageDownload, so
// an invalid request or a nonregular destination fails before any
// temporary file is created and leaves existing output exactly as it
// was. The returned error, if any, is exactly what the caller should
// report; this function never calls os.Exit, so tests can call it
// directly.
func runDownloadRaw(ctx context.Context, downloader rawDownloader, rawURL, outputPath string, quiet bool, region string) error {
	var bucket, key string
	var err error
	switch {
	case strings.HasPrefix(rawURL, "s3://"):
		bucket, key, err = parseS3URL(rawURL)
	case strings.HasPrefix(rawURL, "gs://"):
		bucket, key, err = parseGCSURL(rawURL)
	default:
		return fmt.Errorf("URL must start with s3:// or gs://")
	}
	if err != nil {
		return err
	}

	// Validate the required S3 region before anything ever touches
	// outputPath: once this passed, a GCS download (which never needs
	// a region) has nothing left to validate, and an S3 download knows
	// it has a region.
	if strings.HasPrefix(rawURL, "s3://") && region == "" {
		return fmt.Errorf("--region flag is required for S3 operations")
	}

	// If output path is a directory, use the filename from the key.
	if stat, statErr := os.Stat(outputPath); statErr == nil && stat.IsDir() {
		outputPath = filepath.Join(outputPath, path.Base(key))
	}

	// Create output directory if it doesn't exist.
	if err := os.MkdirAll(filepath.Dir(outputPath), 0755); err != nil {
		return fmt.Errorf("create output directory: %w", err)
	}

	// The object's size isn't known here without an extra backend
	// call, so this is a byte-count spinner, same as the erasure-
	// coded download's bar before DownloadFile learns the size.
	bar := newProgressBarFn(-1, quiet, "downloading")

	err = stageDownload(outputPath, func(f *os.File) error {
		var dest io.WriterAt = f
		if bar != nil {
			dest = &progressWriterAt{w: f, bar: bar}
		}
		if strings.HasPrefix(rawURL, "s3://") {
			return downloader.DownloadFromRepository(ctx, bucket, key, dest, objectstore.S3Type, region)
		}
		return downloader.DownloadFromRepository(ctx, bucket, key, dest, objectstore.GCSType, "")
	})
	if err != nil {
		if bar != nil {
			bar.Exit()
		}
		return err
	}
	if bar != nil {
		bar.Finish()
	}
	return nil
}

var downloadRawCmd = &cobra.Command{
	Use:   "download-raw [s3://bucket/object | gs://bucket/object] [output-path]",
	Short: "Download a file directly without erasure coding from S3 or GCS",
	Args:  cobra.ExactArgs(2),
	Run: func(cmd *cobra.Command, args []string) {
		url, outputPath := args[0], args[1]
		quiet, _ := cmd.Flags().GetBool("quiet")
		region, _ := cmd.Flags().GetString("region")

		if err := runDownloadRaw(rootCtx, rawFileService, url, outputPath, quiet, region); err != nil {
			fmt.Fprintf(os.Stderr, "Error downloading file: %v\n", err)
			os.Exit(1)
		}

		fmt.Printf("File downloaded successfully: %s -> %s\n", url, outputPath)
	},
}

// progressWriterAt wraps a WriterAt with a progress bar, tracking bytes
// written - used by download-raw, the only remaining caller that shows
// progress for a WriterAt-based download (the erasure-coded path writes
// sequentially and uses an io.Writer instead; see downloadToFile).
type progressWriterAt struct {
	w   io.WriterAt
	bar progressCloser
}

func (pw *progressWriterAt) WriteAt(p []byte, off int64) (int, error) {
	n, err := pw.w.WriteAt(p, off)
	if n > 0 {
		pw.bar.Write(p[:n])
	}
	return n, err
}

var deleteCmd = &cobra.Command{
	Use:   "delete [zs://bucket/prefix/object]",
	Short: "Delete a file from cloud storage",
	Args:  cobra.ExactArgs(1),
	Run: func(cmd *cobra.Command, args []string) {
		requireBuckets()
		zsURL := args[0]

		// Parse zs:// URL to extract key
		key, err := parseZsURL(zsURL)
		if err != nil {
			fmt.Fprintf(os.Stderr, "Error: %v\n", err)
			os.Exit(1)
		}

		err = fileService.DeleteFile(rootCtx, key)
		if err != nil {
			fmt.Fprintf(os.Stderr, "Error deleting file: %v\n", err)
			os.Exit(1)
		}
		fmt.Printf("File deleted successfully: %s\n", key)
	},
}

var deleteRawCmd = &cobra.Command{
	Use:   "delete-raw [s3://bucket/object | gs://bucket/object]",
	Short: "Delete a file directly without erasure coding from S3 or GCS",
	Args:  cobra.ExactArgs(1),
	Run: func(cmd *cobra.Command, args []string) {
		url := args[0]

		var bucket, key string
		var err error

		// Parse URL based on scheme
		if strings.HasPrefix(url, "s3://") {
			bucket, key, err = parseS3URL(url)
		} else if strings.HasPrefix(url, "gs://") {
			bucket, key, err = parseGCSURL(url)
		} else {
			fmt.Fprintf(os.Stderr, "Error: URL must start with s3:// or gs://\n")
			os.Exit(1)
		}

		if err != nil {
			fmt.Fprintf(os.Stderr, "Error: %v\n", err)
			os.Exit(1)
		}

		region, _ := cmd.Flags().GetString("region")

		// Route to appropriate repository
		if strings.HasPrefix(url, "s3://") {
			if region == "" {
				fmt.Fprintf(os.Stderr, "Error: --region flag is required for S3 operations\n")
				os.Exit(1)
			}
			err = rawFileService.DeleteFromRepository(rootCtx, bucket, key, objectstore.S3Type, region)
		} else {
			err = rawFileService.DeleteFromRepository(rootCtx, bucket, key, objectstore.GCSType, "")
		}

		if err != nil {
			fmt.Fprintf(os.Stderr, "Error deleting file: %v\n", err)
			os.Exit(1)
		}
		fmt.Printf("File deleted successfully: %s\n", url)
	},
}

var listCmd = &cobra.Command{
	Use:   "list [zs://bucket/prefix]",
	Short: "List files in cloud storage",
	Args:  cobra.ExactArgs(1),
	Run: func(cmd *cobra.Command, args []string) {
		requireBuckets()
		zsURL := args[0]

		// Parse zs:// URL to extract prefix
		prefix, err := parseZsURL(zsURL)
		if err != nil {
			fmt.Fprintf(os.Stderr, "Error: %v\n", err)
			os.Exit(1)
		}

		// Remove trailing slash for consistent prefix matching
		prefix = listingPrefix(strings.TrimSuffix(prefix, "/"))

		files, err := fileService.ListFiles(rootCtx, prefix)
		if err != nil {
			fmt.Fprintf(os.Stderr, "Error listing files: %v\n", err)
			os.Exit(1)
		}

		if len(files) == 0 {
			fmt.Printf("No files found in %s\n", zsURL)
			return
		}

		fmt.Printf("Files in %s:\n", zsURL)
		for _, file := range files {
			fmt.Printf("  %s/%s\n", file.Prefix, file.FileName)
		}
	},
}

func init() {
	uploadCmd.Flags().BoolVarP(&quiet, "quiet", "q", false, "Suppress progress bars")
	uploadCmd.Flags().Int("data-shards", 4, "Number of data shards for erasure coding")
	uploadCmd.Flags().Int("parity-shards", 2, "Number of parity shards for erasure coding")
	uploadCmd.Flags().String("memory-limit", "", "Memory limit for operation (e.g., '512MB', '1GB')")
	uploadRawCmd.Flags().BoolVarP(&quiet, "quiet", "q", false, "Suppress progress bars")
	uploadRawCmd.Flags().String("region", "", "AWS region for S3 bucket (required for S3)")
	downloadCmd.Flags().BoolVarP(&quiet, "quiet", "q", false, "Suppress progress bars")
	downloadCmd.Flags().String("memory-limit", "", "Memory limit for operation (e.g., '512MB', '1GB')")
	downloadRawCmd.Flags().BoolVarP(&quiet, "quiet", "q", false, "Suppress progress bars")
	downloadRawCmd.Flags().String("region", "", "AWS region for S3 bucket (required for S3)")
	deleteRawCmd.Flags().String("region", "", "AWS region for S3 bucket (required for S3)")
	rootCmd.AddCommand(uploadCmd)
	rootCmd.AddCommand(uploadRawCmd)
	rootCmd.AddCommand(downloadCmd)
	rootCmd.AddCommand(downloadRawCmd)
	rootCmd.AddCommand(deleteCmd)
	rootCmd.AddCommand(deleteRawCmd)
	rootCmd.AddCommand(listCmd)
}
