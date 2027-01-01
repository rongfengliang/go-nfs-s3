package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/rongfengliang/go-nfs-s3/internal/s3fs"
	nfs "github.com/willscott/go-nfs"
	nfshelper "github.com/willscott/go-nfs/helpers"
)

func env(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}

func main() {
	listenAddr := flag.String("listen", env("NFS_LISTEN_ADDR", ":2049"), "NFS TCP listen address")
	bucket := flag.String("bucket", env("S3_BUCKET", ""), "S3 bucket name")
	prefix := flag.String("prefix", env("S3_PREFIX", ""), "S3 key prefix")
	region := flag.String("region", env("AWS_REGION", "us-east-1"), "S3 region")
	endpoint := flag.String("endpoint", env("S3_ENDPOINT", ""), "S3-compatible endpoint (MinIO or OSS)")
	accessKey := flag.String("access-key", env("AWS_ACCESS_KEY_ID", ""), "S3 access key")
	secretKey := flag.String("secret-key", env("AWS_SECRET_ACCESS_KEY", ""), "S3 secret key")
	sessionToken := flag.String("session-token", env("AWS_SESSION_TOKEN", ""), "S3 session token")
	forcePathStyle := flag.Bool("force-path-style", envBool("S3_FORCE_PATH_STYLE", false), "Use path-style S3 addresses")
	cacheSize := flag.Int("cache-size", envInt("NFS_CACHE_SIZE", 1024), "Number of NFS file handles to cache")
	largeFileThreshold := flag.String("large-file-threshold", env("NFS_LARGE_FILE_THRESHOLD", "32MB"), "Threshold to switch to disk-backed buffering, supports B/KB/MB/GB")
	multipartPartSize := flag.String("multipart-part-size", env("S3_MULTIPART_PART_SIZE", "8MB"), "S3 multipart upload part size, supports B/KB/MB/GB and must be >=5MB")
	multipartWorkers := flag.Int("multipart-workers", envInt("S3_MULTIPART_WORKERS", 4), "Concurrent S3 multipart upload workers")
	metadataCacheTTL := flag.Duration("metadata-cache-ttl", envDuration("S3_METADATA_CACHE_TTL", time.Second), "S3 metadata and directory cache TTL; 0 disables")
	flag.Parse()

	if *bucket == "" {
		log.Fatal("S3_BUCKET or -bucket is required")
	}

	ctx := context.Background()
	loadOptions := []func(*config.LoadOptions) error{
		config.WithRegion(*region),
	}
	if *endpoint != "" {
		loadOptions = append(loadOptions,
			config.WithRequestChecksumCalculation(aws.RequestChecksumCalculationWhenRequired),
			config.WithResponseChecksumValidation(aws.ResponseChecksumValidationWhenRequired),
		)
	}
	if *accessKey != "" || *secretKey != "" {
		loadOptions = append(loadOptions, config.WithCredentialsProvider(credentials.NewStaticCredentialsProvider(
			*accessKey, *secretKey, *sessionToken,
		)))
	}
	cfg, err := config.LoadDefaultConfig(ctx, loadOptions...)
	if err != nil {
		log.Fatalf("load AWS configuration: %v", err)
	}

	s3Options := func(options *s3.Options) {
		options.UsePathStyle = *forcePathStyle
		if *endpoint != "" {
			options.BaseEndpoint = aws.String(*endpoint)
		}
	}
	client := s3.NewFromConfig(cfg, s3Options)
	fs, err := s3fs.New(client, s3fs.Config{
		Bucket:             *bucket,
		Prefix:             *prefix,
		LargeFileThreshold: s3fs.ParseBytes(*largeFileThreshold, 32*1024*1024),
		MultipartPartSize:  s3fs.ParseBytes(*multipartPartSize, 8*1024*1024),
		MultipartWorkers:   *multipartWorkers,
		MetadataCacheTTL:   *metadataCacheTTL,
	})
	if err != nil {
		log.Fatal(err)
	}

	listener, err := net.Listen("tcp", *listenAddr)
	if err != nil {
		log.Fatalf("listen on %s: %v", *listenAddr, err)
	}
	log.Printf("NFS server listening on %s, exporting s3://%s/%s", listener.Addr(), *bucket, *prefix)

	handler := nfshelper.NewNullAuthHandler(fs)
	cachingHandler := nfshelper.NewCachingHandler(handler, *cacheSize)
	if err := nfs.Serve(listener, cachingHandler); err != nil {
		fmt.Fprintf(os.Stderr, "NFS server stopped: %v\n", err)
	}
}

func envBool(name string, fallback bool) bool {
	value := os.Getenv(name)
	if value == "" {
		return fallback
	}
	result, err := strconv.ParseBool(value)
	if err != nil {
		return fallback
	}
	return result
}

func envInt(name string, fallback int) int {
	value := os.Getenv(name)
	if value == "" {
		return fallback
	}
	result, err := strconv.Atoi(value)
	if err != nil {
		return fallback
	}
	return result
}

func envDuration(name string, fallback time.Duration) time.Duration {
	value := os.Getenv(name)
	if value == "" {
		return fallback
	}
	result, err := time.ParseDuration(value)
	if err != nil {
		return fallback
	}
	return result
}
