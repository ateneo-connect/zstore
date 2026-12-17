// Package service provides the core business logic for the erasure coding object storage system.
// This file implements the RawFileService for direct file operations without erasure coding.
//
// RawFileService provides simple, direct file operations:
// - Single-bucket upload/download without erasure coding
// - Direct repository access for simple use cases
// - No metadata or sharding overhead
//
// Key Operations:
// - UploadToS3/UploadToGCS: Direct upload to storage without sharding
// - DownloadFromS3/DownloadFromGCS: Direct download from storage without reconstruction
//
// Use Cases:
// - Simple file storage without fault tolerance requirements
// - Legacy system integration
// - Testing and development scenarios
// - Backup of non-critical files
package service

import (
	"context"
	"io"

	log "github.com/sirupsen/logrus"
	"github.com/zzenonn/zstore/internal/repository/objectstore"
)

// repositoryFactory is the subset of *objectstore.ObjectRepositoryFactory
// RawFileService needs: a private interface, not the concrete factory
// type, so a service-package test can supply a neutral recording
// repository (without any provider SDK import, and without a production
// provider switch) in place of the real factory, which already satisfies
// this interface.
type repositoryFactory interface {
	CreateRepository(objectstore.BucketConfig) (objectstore.ObjectRepository, error)
}

// RawFileService provides direct file operations without erasure coding using existing repositories
type RawFileService struct {
	factory repositoryFactory
}

// NewRawFileService creates a new RawFileService that uses the repository factory
func NewRawFileService(factory repositoryFactory) *RawFileService {
	return &RawFileService{
		factory: factory,
	}
}

// UploadToRepository uploads a file directly to a repository without
// erasure coding. reader may already be wrapped with a progress bar by
// the caller (see cmd's upload-raw, the only caller that shows one).
// options is forwarded unchanged to the repository: this service never
// seeks, counts, buffers, or otherwise interprets it.
func (r *RawFileService) UploadToRepository(ctx context.Context, bucketName, key string, reader io.Reader, providerType objectstore.RepositoryType, region string, options objectstore.UploadOptions) error {
	log.Debugf("Uploading raw file %s to bucket %s", key, bucketName)

	// Create repository for this bucket with specified provider type and region
	repo, err := r.createRepositoryForBucket(bucketName, providerType, region)
	if err != nil {
		return err
	}

	_, err = repo.Upload(ctx, key, reader, options)
	return err
}

// DownloadFromRepository downloads a file directly from a repository
// without erasure coding. dest may already be wrapped with a progress
// bar by the caller (see cmd's download-raw, the only caller that shows
// one).
func (r *RawFileService) DownloadFromRepository(ctx context.Context, bucketName, key string, dest io.WriterAt, providerType objectstore.RepositoryType, region string) error {
	log.Debugf("Downloading raw file %s from bucket %s", key, bucketName)

	// Create repository for this bucket with specified provider type and region
	repo, err := r.createRepositoryForBucket(bucketName, providerType, region)
	if err != nil {
		return err
	}

	return repo.Download(ctx, key, dest)
}

// DeleteFromRepository deletes a file directly from a repository without erasure coding
func (r *RawFileService) DeleteFromRepository(ctx context.Context, bucketName, key string, providerType objectstore.RepositoryType, region string) error {
	log.Debugf("Deleting raw file %s from bucket %s", key, bucketName)

	// Create repository for this bucket with specified provider type and region
	repo, err := r.createRepositoryForBucket(bucketName, providerType, region)
	if err != nil {
		return err
	}

	return repo.Delete(ctx, key)
}

// createRepositoryForBucket creates a repository based on bucket name, provider type, and region
func (r *RawFileService) createRepositoryForBucket(bucketName string, providerType objectstore.RepositoryType, region string) (objectstore.ObjectRepository, error) {
	config := objectstore.BucketConfig{
		Name:   bucketName,
		Type:   providerType,
		Region: region,
	}
	return r.factory.CreateRepository(config)
}
