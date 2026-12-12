package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"strings"
	"time"

	"github.com/spf13/cobra"
	"github.com/zzenonn/zstore/internal/config"
	"github.com/zzenonn/zstore/internal/repository/objectstore"
	"github.com/zzenonn/zstore/internal/service"
)

// defaultParallelSegments is min(NumCPU, 4): enough to pipeline segment
// encode/upload without creating more concurrent segment buffers than are
// likely to help on typical hosts.
func defaultParallelSegments() int {
	n := runtime.NumCPU()
	if n > 4 {
		n = 4
	}
	if n < 1 {
		n = 1
	}
	return n
}

var quiet bool

// parseZsURL parses a zs:// URL and returns the key
func parseZsURL(zsURL string) (string, error) {
	if !strings.HasPrefix(zsURL, "zs://") {
		return "", fmt.Errorf("URL must start with zs://")
	}
	return strings.TrimPrefix(zsURL, "zs://"), nil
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
	limitBytes, err := config.ParseMemoryLimit(memoryLimit)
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
		filePath := args[0]

		// Auto-detect destination if not provided or if destination ends with /
		var key string
		if len(args) == 2 {
			// Parse zs:// URL to extract key
			var err error
			key, err = parseZsURL(args[1])
			if err != nil {
				fmt.Printf("Error: %v\n", err)
				return
			}
			// If key ends with /, append filename
			if strings.HasSuffix(key, "/") {
				key = key + filepath.Base(filePath)
			}
		} else {
			// Use source filename as destination key
			key = filepath.Base(filePath)
		}

		file, err := os.Open(filePath)
		if err != nil {
			fmt.Printf("Error opening file: %v\n", err)
			return
		}
		defer file.Close()

		quiet, _ := cmd.Flags().GetBool("quiet")
		dataShards, _ := cmd.Flags().GetInt("data-shards")
		parityShards, _ := cmd.Flags().GetInt("parity-shards")
		concurrency, _ := cmd.Flags().GetInt("concurrency")
		legacy, _ := cmd.Flags().GetBool("legacy")
		memoryLimit, _ := cmd.Flags().GetString("memory-limit")

		// Apply memory limit if set
		if err := applyMemoryLimit(memoryLimit); err != nil {
			fmt.Printf("Error setting memory limit: %v\n", err)
			return
		}

		if legacy {
			chunkSizeStr, _ := cmd.Flags().GetString("chunk-size")
			chunkSize, err := config.ParseSize(chunkSizeStr)
			if err != nil {
				fmt.Printf("Error parsing chunk size: %v\n", err)
				return
			}
			if chunkSize <= 0 {
				chunkSize = 16 * 1024 * 1024 // Default to 16MB
			}
			chunkMethod, _ := cmd.Flags().GetString("chunk-method")

			err = fileService.UploadFile(context.Background(), key, file, quiet, dataShards, parityShards, concurrency, chunkSize, chunkMethod)
			if err != nil {
				fmt.Printf("Error uploading file: %v\n", err)
				return
			}
			fmt.Printf("File uploaded successfully: %s -> %s\n", filePath, key)
			return
		}

		segmentSizeStr, _ := cmd.Flags().GetString("segment-size")
		segmentSize, err := config.ParseSize(segmentSizeStr)
		if err != nil {
			fmt.Printf("Error parsing segment size: %v\n", err)
			return
		}
		blockSizeStr, _ := cmd.Flags().GetString("block-size")
		blockSize, err := config.ParseSize(blockSizeStr)
		if err != nil {
			fmt.Printf("Error parsing block size: %v\n", err)
			return
		}
		parallelSegments, _ := cmd.Flags().GetInt("parallel-segments")
		fileService.SetParallelSegments(parallelSegments)
		shardRetryAttempts, _ := cmd.Flags().GetInt("shard-retry-attempts")
		cleanupTimeoutStr, _ := cmd.Flags().GetString("cleanup-timeout")
		cleanupTimeout, err := time.ParseDuration(cleanupTimeoutStr)
		if err != nil {
			fmt.Printf("Error parsing cleanup timeout: %v\n", err)
			return
		}

		err = fileService.UploadFileV2(context.Background(), key, file, service.UploadV2Params{
			DataShards:       dataShards,
			ParityShards:     parityShards,
			SegmentSize:      segmentSize,
			BlockSize:        blockSize,
			ParallelSegments: parallelSegments,
			ShardRetryLimit:  shardRetryAttempts,
			CleanupTimeout:   cleanupTimeout,
		})
		if err != nil {
			fmt.Printf("Error uploading file: %v\n", err)
			cleanupCtx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
			defer cancel()
			if waitErr := fileService.WaitForCleanup(cleanupCtx); waitErr != nil {
				fmt.Printf("Cleanup of partially-uploaded shards did not finish within %s: %v\n", cleanupTimeout, waitErr)
			}
			os.Exit(1)
		}
		fmt.Printf("File uploaded successfully: %s -> %s\n", filePath, key)
	},
}

var uploadRawCmd = &cobra.Command{
	Use:   "upload-raw [file-path] [s3://bucket/object | gs://bucket/object]",
	Short: "Upload a file directly without erasure coding to S3 or GCS",
	Args:  cobra.RangeArgs(1, 2),
	Run: func(cmd *cobra.Command, args []string) {
		filePath := args[0]

		if len(args) < 2 {
			fmt.Printf("Error: destination URL is required (s3://bucket/key or gs://bucket/key)\n")
			return
		}

		url := args[1]
		var bucket, key string
		var err error

		// Parse URL based on scheme
		if strings.HasPrefix(url, "s3://") {
			bucket, key, err = parseS3URL(url)
		} else if strings.HasPrefix(url, "gs://") {
			bucket, key, err = parseGCSURL(url)
		} else {
			fmt.Printf("Error: URL must start with s3:// or gs://\n")
			return
		}

		if err != nil {
			fmt.Printf("Error: %v\n", err)
			return
		}

		// If key ends with / or is empty, append filename
		if key == "" || strings.HasSuffix(key, "/") {
			key = key + filepath.Base(filePath)
		}

		file, err := os.Open(filePath)
		if err != nil {
			fmt.Printf("Error opening file: %v\n", err)
			return
		}
		defer file.Close()

		quiet, _ := cmd.Flags().GetBool("quiet")
		region, _ := cmd.Flags().GetString("region")

		// Route to appropriate repository
		if strings.HasPrefix(url, "s3://") {
			if region == "" {
				fmt.Printf("Error: --region flag is required for S3 operations\n")
				return
			}
			err = rawFileService.UploadToRepository(context.Background(), bucket, key, file, quiet, objectstore.S3Type, region)
			if err != nil {
				fmt.Printf("Error uploading to S3: %v\n", err)
				return
			}
			fmt.Printf("File uploaded successfully: %s -> s3://%s/%s\n", filePath, bucket, key)
		} else {
			err = rawFileService.UploadToRepository(context.Background(), bucket, key, file, quiet, objectstore.GCSType, "")
			if err != nil {
				fmt.Printf("Error uploading to GCS: %v\n", err)
				return
			}
			fmt.Printf("File uploaded successfully: %s -> gs://%s/%s\n", filePath, bucket, key)
		}
	},
}

var downloadCmd = &cobra.Command{
	Use:   "download [zs://bucket/prefix/object] [output-path]",
	Short: "Download a file with erasure coding reconstruction",
	Args:  cobra.ExactArgs(2),
	Run: func(cmd *cobra.Command, args []string) {
		zsURL, outputPath := args[0], args[1]

		// Parse zs:// URL to extract key
		key, err := parseZsURL(zsURL)
		if err != nil {
			fmt.Printf("Error: %v\n", err)
			return
		}

		quiet, _ := cmd.Flags().GetBool("quiet")
		concurrency, _ := cmd.Flags().GetInt("concurrency")
		verifyIntegrity, _ := cmd.Flags().GetBool("verify-integrity")
		chunked, _ := cmd.Flags().GetBool("chunked")
		parallelSegments, _ := cmd.Flags().GetInt("parallel-segments")
		bucketFailureLimit, _ := cmd.Flags().GetInt("bucket-failure-limit")
		memoryLimit, _ := cmd.Flags().GetString("memory-limit")

		// Apply memory limit if set
		if err := applyMemoryLimit(memoryLimit); err != nil {
			fmt.Printf("Error setting memory limit: %v\n", err)
			return
		}

		// If output path is a directory, use the filename from the key
		if stat, err := os.Stat(outputPath); err == nil && stat.IsDir() {
			fileName := filepath.Base(key)
			outputPath = filepath.Join(outputPath, fileName)
		}

		// Create output directory if it doesn't exist
		if err := os.MkdirAll(filepath.Dir(outputPath), 0755); err != nil {
			fmt.Printf("Error creating output directory: %v\n", err)
			return
		}

		outFile, err := os.Create(outputPath)
		if err != nil {
			fmt.Printf("Error creating output file: %v\n", err)
			return
		}
		defer outFile.Close()

		fileService.SetConcurrency(concurrency)
		fileService.SetParallelSegments(parallelSegments)
		fileService.SetBucketFailureLimit(bucketFailureLimit)
		err = fileService.DownloadFile(context.Background(), key, outFile, quiet, verifyIntegrity, chunked)
		if err != nil {
			fmt.Printf("Error downloading file: %v\n", err)
			return
		}

		fmt.Printf("File downloaded successfully: %s -> %s\n", key, outputPath)
	},
}

var downloadRawCmd = &cobra.Command{
	Use:   "download-raw [s3://bucket/object | gs://bucket/object] [output-path]",
	Short: "Download a file directly without erasure coding from S3 or GCS",
	Args:  cobra.ExactArgs(2),
	Run: func(cmd *cobra.Command, args []string) {
		url, outputPath := args[0], args[1]

		var bucket, key string
		var err error

		// Parse URL based on scheme
		if strings.HasPrefix(url, "s3://") {
			bucket, key, err = parseS3URL(url)
		} else if strings.HasPrefix(url, "gs://") {
			bucket, key, err = parseGCSURL(url)
		} else {
			fmt.Printf("Error: URL must start with s3:// or gs://\n")
			return
		}

		if err != nil {
			fmt.Printf("Error: %v\n", err)
			return
		}

		quiet, _ := cmd.Flags().GetBool("quiet")
		region, _ := cmd.Flags().GetString("region")

		// If output path is a directory, use the filename from the key
		if stat, err := os.Stat(outputPath); err == nil && stat.IsDir() {
			fileName := filepath.Base(key)
			outputPath = filepath.Join(outputPath, fileName)
		}

		// Create output directory if it doesn't exist
		if err := os.MkdirAll(filepath.Dir(outputPath), 0755); err != nil {
			fmt.Printf("Error creating output directory: %v\n", err)
			return
		}

		outFile, err := os.Create(outputPath)
		if err != nil {
			fmt.Printf("Error creating output file: %v\n", err)
			return
		}
		defer outFile.Close()

		// Route to appropriate repository
		if strings.HasPrefix(url, "s3://") {
			if region == "" {
				fmt.Printf("Error: --region flag is required for S3 operations\n")
				return
			}
			err = rawFileService.DownloadFromRepository(context.Background(), bucket, key, outFile, quiet, objectstore.S3Type, region)
		} else {
			err = rawFileService.DownloadFromRepository(context.Background(), bucket, key, outFile, quiet, objectstore.GCSType, "")
		}

		if err != nil {
			fmt.Printf("Error downloading file: %v\n", err)
			return
		}

		fmt.Printf("File downloaded successfully: %s -> %s\n", url, outputPath)
	},
}

var deleteCmd = &cobra.Command{
	Use:   "delete [zs://bucket/prefix/object]",
	Short: "Delete a file from cloud storage",
	Args:  cobra.ExactArgs(1),
	Run: func(cmd *cobra.Command, args []string) {
		zsURL := args[0]

		// Parse zs:// URL to extract key
		key, err := parseZsURL(zsURL)
		if err != nil {
			fmt.Printf("Error: %v\n", err)
			return
		}

		err = fileService.DeleteFile(context.Background(), key)
		if err != nil {
			fmt.Printf("Error deleting file: %v\n", err)
			return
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
			fmt.Printf("Error: URL must start with s3:// or gs://\n")
			return
		}

		if err != nil {
			fmt.Printf("Error: %v\n", err)
			return
		}

		region, _ := cmd.Flags().GetString("region")

		// Route to appropriate repository
		if strings.HasPrefix(url, "s3://") {
			if region == "" {
				fmt.Printf("Error: --region flag is required for S3 operations\n")
				return
			}
			err = rawFileService.DeleteFromRepository(context.Background(), bucket, key, objectstore.S3Type, region)
		} else {
			err = rawFileService.DeleteFromRepository(context.Background(), bucket, key, objectstore.GCSType, "")
		}

		if err != nil {
			fmt.Printf("Error deleting file: %v\n", err)
			return
		}
		fmt.Printf("File deleted successfully: %s\n", url)
	},
}

var listCmd = &cobra.Command{
	Use:   "list [zs://bucket/prefix]",
	Short: "List files in cloud storage",
	Args:  cobra.ExactArgs(1),
	Run: func(cmd *cobra.Command, args []string) {
		zsURL := args[0]

		// Parse zs:// URL to extract prefix
		prefix, err := parseZsURL(zsURL)
		if err != nil {
			fmt.Printf("Error: %v\n", err)
			return
		}

		// Remove trailing slash for consistent prefix matching
		prefix = strings.TrimSuffix(prefix, "/")

		files, err := fileService.ListFiles(context.Background(), prefix)
		if err != nil {
			fmt.Printf("Error listing files: %v\n", err)
			return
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
	uploadCmd.Flags().Int("concurrency", 3, "Number of concurrent shard uploads (legacy path only)")
	uploadCmd.Flags().Bool("legacy", false, "Use the pre-streaming upload path (whole-object or --chunk-method chunked) instead of version-2 streaming striped upload")
	uploadCmd.Flags().String("chunk-size", "16MB", "Target chunk size for --legacy chunked uploads (e.g., '16MB', '1GB', '512KB')")
	uploadCmd.Flags().String("chunk-method", "none", "Chunking method for --legacy uploads: none, fixed, equal-split")
	uploadCmd.Flags().String("segment-size", "1GB", "Segment size for version-2 streaming uploads: the unit of parallelism, retry and placement (e.g. '1GB', '256MB')")
	uploadCmd.Flags().String("block-size", "1MB", "Stripe block size for version-2 streaming uploads: the unit of encoding and memory (e.g. '1MB', '512KB')")
	uploadCmd.Flags().Int("parallel-segments", defaultParallelSegments(), "Number of segments to encode and upload at once (version-2 path)")
	uploadCmd.Flags().Int("shard-retry-attempts", 3, "Maximum attempts (first try plus retries) for one shard's upload before the upload fails (version-2 path)")
	uploadCmd.Flags().String("cleanup-timeout", "60s", "Time budget for best-effort cleanup of a failed upload's shards, and how long the CLI waits for it to finish (version-2 path)")
	uploadCmd.Flags().String("memory-limit", "", "Memory limit for operation (e.g., '512MB', '1GB')")
	uploadRawCmd.Flags().BoolVarP(&quiet, "quiet", "q", false, "Suppress progress bars")
	uploadRawCmd.Flags().String("region", "", "AWS region for S3 bucket (required for S3)")
	downloadCmd.Flags().BoolVarP(&quiet, "quiet", "q", false, "Suppress progress bars")
	downloadCmd.Flags().Int("concurrency", 3, "Number of concurrent shard downloads (legacy/chunked path only)")
	downloadCmd.Flags().Bool("verify-integrity", false, "Verify shard integrity using CRC64 hashes (legacy/chunked path only; version-2 objects always verify the whole-object SHA-256)")
	downloadCmd.Flags().Bool("chunked", true, "Download as chunked if available (pre-version-2 objects only)")
	downloadCmd.Flags().Int("parallel-segments", defaultParallelSegments(), "Number of segments to decode at once (version-2 objects only)")
	downloadCmd.Flags().Int("bucket-failure-limit", 3, "Read failures tolerated from one bucket before treating it as down for the rest of the download (version-2 objects only)")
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
