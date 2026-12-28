// Package storage keeps uploaded audio in S3-compatible object storage.
package storage

import (
	"context"
	"fmt"
	"log"
	"net/url"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/minio/minio-go/v7/pkg/lifecycle"

	"github.com/Taufik041/langgenie/gateway/internal/config"
)

type Store struct {
	client *minio.Client
	signer *minio.Client // same storage, under the host name workers use
	bucket string
	region string
}

func New(cfg config.Config) (*Store, error) {
	client, err := connect(cfg, cfg.S3Endpoint)
	if err != nil {
		return nil, fmt.Errorf("S3_ENDPOINT: %w", err)
	}
	signer, err := connect(cfg, cfg.S3SignEndpoint)
	if err != nil {
		return nil, fmt.Errorf("S3_SIGN_ENDPOINT: %w", err)
	}
	return &Store{client: client, signer: signer, bucket: cfg.S3Bucket, region: cfg.S3Region}, nil
}

func connect(cfg config.Config, endpoint string) (*minio.Client, error) {
	u, err := url.Parse(endpoint)
	if err != nil {
		return nil, err
	}
	if u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
		return nil, fmt.Errorf("want http(s)://host[:port]")
	}
	return minio.New(u.Host, &minio.Options{
		Creds:  credentials.NewStaticV4(cfg.S3AccessKey, cfg.S3SecretKey, ""),
		Secure: u.Scheme == "https",
		Region: cfg.S3Region, // known up front, so signing never needs a network call
	})
}

// EnsureBucket creates the bucket if it's missing, waiting while storage comes up.
func (s *Store) EnsureBucket(ctx context.Context) error {
	for attempt := 1; ; attempt++ {
		err := s.ensureBucket(ctx)
		if err == nil {
			return nil
		}
		if attempt == 30 || ctx.Err() != nil {
			return fmt.Errorf("could not reach object storage: %w", err)
		}
		log.Printf("[storage] waiting for object storage (%d/30)", attempt)
		select {
		case <-ctx.Done():
		case <-time.After(2 * time.Second):
		}
	}
}

func (s *Store) ensureBucket(ctx context.Context) error {
	if err := s.createBucket(ctx); err != nil {
		return err
	}
	// audio is deleted a day after its job ends. This catches a file whose gateway died before it
	// could store the job; a job and its day are over well within three.
	rules := lifecycle.NewConfiguration()
	rules.Rules = []lifecycle.Rule{{ID: "forgotten-audio", Status: "Enabled",
		RuleFilter: lifecycle.Filter{Prefix: "audio/"}, Expiration: lifecycle.Expiration{Days: 3}}}
	if err := s.client.SetBucketLifecycle(ctx, s.bucket, rules); err != nil {
		log.Printf("[storage] could not set the bucket's expiry rule: %v", err)
	}
	return nil
}

func (s *Store) createBucket(ctx context.Context) error {
	exists, err := s.client.BucketExists(ctx, s.bucket)
	if err != nil || exists {
		return err
	}
	err = s.client.MakeBucket(ctx, s.bucket, minio.MakeBucketOptions{Region: s.region})
	if minio.ToErrorResponse(err).Code == "BucketAlreadyOwnedByYou" { // another replica was first
		return nil
	}
	return err
}

func (s *Store) PutFile(ctx context.Context, key, path string) error {
	_, err := s.client.FPutObject(ctx, s.bucket, key, path,
		minio.PutObjectOptions{ContentType: "application/octet-stream"})
	return err
}

// Delete removes an object; one that's already gone is fine.
func (s *Store) Delete(ctx context.Context, key string) error {
	return s.client.RemoveObject(ctx, s.bucket, key, minio.RemoveObjectOptions{})
}

// SignedURL lets its holder read one object for a while. It is a credential: never log it.
func (s *Store) SignedURL(ctx context.Context, key string, ttl time.Duration) (string, error) {
	u, err := s.signer.PresignedGetObject(ctx, s.bucket, key, ttl, nil)
	if err != nil {
		return "", err
	}
	return u.String(), nil
}
