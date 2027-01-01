package s3fs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/go-git/go-billy/v5"
)

const (
	defaultLargeFileThreshold = int64(32 * 1024 * 1024)
	defaultMultipartPartSize  = int64(8 * 1024 * 1024)
	defaultMultipartWorkers   = 4
	maxMetadataCacheEntries   = 4096
	minMultipartPartSize      = int64(5 * 1024 * 1024)
)

type Config struct {
	Bucket             string
	Prefix             string
	LargeFileThreshold int64
	MultipartPartSize  int64
	MultipartWorkers   int
	MetadataCacheTTL   time.Duration
}

type S3Client interface {
	GetObject(context.Context, *s3.GetObjectInput, ...func(*s3.Options)) (*s3.GetObjectOutput, error)
	PutObject(context.Context, *s3.PutObjectInput, ...func(*s3.Options)) (*s3.PutObjectOutput, error)
	DeleteObject(context.Context, *s3.DeleteObjectInput, ...func(*s3.Options)) (*s3.DeleteObjectOutput, error)
	HeadObject(context.Context, *s3.HeadObjectInput, ...func(*s3.Options)) (*s3.HeadObjectOutput, error)
	ListObjectsV2(context.Context, *s3.ListObjectsV2Input, ...func(*s3.Options)) (*s3.ListObjectsV2Output, error)
	CopyObject(context.Context, *s3.CopyObjectInput, ...func(*s3.Options)) (*s3.CopyObjectOutput, error)
	CreateMultipartUpload(context.Context, *s3.CreateMultipartUploadInput, ...func(*s3.Options)) (*s3.CreateMultipartUploadOutput, error)
	UploadPart(context.Context, *s3.UploadPartInput, ...func(*s3.Options)) (*s3.UploadPartOutput, error)
	CompleteMultipartUpload(context.Context, *s3.CompleteMultipartUploadInput, ...func(*s3.Options)) (*s3.CompleteMultipartUploadOutput, error)
	AbortMultipartUpload(context.Context, *s3.AbortMultipartUploadInput, ...func(*s3.Options)) (*s3.AbortMultipartUploadOutput, error)
}

type FS struct {
	client             S3Client
	bucket             string
	prefix             string
	root               string
	largeFileThreshold int64
	multipartPartSize  int64
	multipartWorkers   int
	cache              *metadataCache
}

func New(client S3Client, cfg Config) (*FS, error) {
	if cfg.Bucket == "" {
		return nil, fmt.Errorf("S3 bucket is required")
	}
	largeFileThreshold := cfg.LargeFileThreshold
	if largeFileThreshold <= 0 {
		largeFileThreshold = defaultLargeFileThreshold
	}
	multipartPartSize := cfg.MultipartPartSize
	if multipartPartSize <= 0 {
		multipartPartSize = defaultMultipartPartSize
	}
	if multipartPartSize < minMultipartPartSize {
		return nil, fmt.Errorf("multipart part size must be >= %d bytes", minMultipartPartSize)
	}
	multipartWorkers := cfg.MultipartWorkers
	if multipartWorkers <= 0 {
		multipartWorkers = defaultMultipartWorkers
	}
	return &FS{
		client:             client,
		bucket:             cfg.Bucket,
		prefix:             strings.Trim(strings.TrimSpace(cfg.Prefix), "/"),
		root:               "/",
		largeFileThreshold: largeFileThreshold,
		multipartPartSize:  multipartPartSize,
		multipartWorkers:   multipartWorkers,
		cache:              newMetadataCache(cfg.MetadataCacheTTL),
	}, nil
}

func (f *FS) Capabilities() billy.Capability {
	return billy.AllCapabilities
}

func cleanName(name string) string {
	name = strings.ReplaceAll(name, "\\", "/")
	name = path.Clean("/" + name)
	return strings.TrimPrefix(name, "/")
}

func (f *FS) key(name string) string {
	name = cleanName(name)
	if f.prefix == "" {
		return name
	}
	if name == "" {
		return f.prefix
	}
	return f.prefix + "/" + name
}

func (f *FS) unkey(key string) string {
	if f.prefix != "" {
		key = strings.TrimPrefix(key, f.prefix+"/")
	}
	return "/" + strings.TrimPrefix(key, "/")
}

func (f *FS) Join(elem ...string) string {
	return path.Join(elem...)
}

func (f *FS) Root() string { return f.root }

func (f *FS) Chroot(name string) (billy.Filesystem, error) {
	name = cleanName(name)
	prefix := f.prefix
	if prefix == "" {
		prefix = name
	} else if name != "" {
		prefix = prefix + "/" + name
	}
	return &FS{
		client:             f.client,
		bucket:             f.bucket,
		prefix:             prefix,
		root:               "/" + name,
		largeFileThreshold: f.largeFileThreshold,
		multipartPartSize:  f.multipartPartSize,
		multipartWorkers:   f.multipartWorkers,
		cache:              f.cache,
	}, nil
}

func (f *FS) Create(name string) (billy.File, error) {
	return f.OpenFile(name, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0666)
}

func (f *FS) Open(name string) (billy.File, error) {
	return f.OpenFile(name, os.O_RDONLY, 0)
}

func (f *FS) OpenFile(name string, flag int, perm os.FileMode) (billy.File, error) {
	name = cleanName(name)
	key := f.key(name)
	file := &File{
		fs: f, name: "/" + name, key: key,
		writable: flag&(os.O_WRONLY|os.O_RDWR) != 0,
		append:   flag&os.O_APPEND != 0,
		modTime:  time.Now(),
		mode:     perm,
	}
	if flag&os.O_TRUNC != 0 {
		file.data = make([]byte, 0)
		file.dirty = true
		file.size = 0
		if file.writable && f.largeFileThreshold == 0 {
			if err := file.spillToTemp(); err != nil {
				return nil, err
			}
		}
	} else {
		head, headErr := f.headObject(key)
		if headErr != nil {
			if flag&os.O_CREATE == 0 {
				return nil, os.ErrNotExist
			}
			file.data = make([]byte, 0)
			file.dirty = true
			file.size = 0
			return file, nil
		}
		size := head.Size()
		file.size = size
		file.modTime = head.ModTime()
		file.mode = head.Mode()
		if !file.writable {
			return file, nil
		}
		if size > f.largeFileThreshold {
			if err := file.spillToTemp(); err != nil {
				return nil, err
			}
			out, err := f.client.GetObject(context.Background(), &s3.GetObjectInput{
				Bucket: aws.String(f.bucket), Key: aws.String(key),
			})
			if err != nil {
				return nil, err
			}
			if _, err := io.Copy(file.tempFile, out.Body); err != nil {
				_ = out.Body.Close()
				return nil, err
			}
			if err := out.Body.Close(); err != nil {
				return nil, err
			}
			if file.append {
				file.pos = size
			}
			return file, nil
		}
		out, err := f.client.GetObject(context.Background(), &s3.GetObjectInput{
			Bucket: aws.String(f.bucket), Key: aws.String(key),
		})
		if err == nil {
			data, readErr := io.ReadAll(out.Body)
			closeErr := out.Body.Close()
			if readErr != nil {
				return nil, readErr
			}
			if closeErr != nil {
				return nil, closeErr
			}
			file.data = data
			file.size = int64(len(data))
			if file.append {
				file.pos = int64(len(data))
			}
			return file, nil
		}
		return nil, err
	}
	return file, nil
}

func (f *FS) Stat(name string) (os.FileInfo, error) {
	name = cleanName(name)
	if name == "" {
		return &fileInfo{name: "/", mode: os.ModeDir | 0755, modTime: time.Now()}, nil
	}
	key := f.key(name)
	info, err := f.headObject(key)
	if err == nil {
		return info, nil
	}
	prefix := strings.TrimSuffix(key, "/") + "/"
	list, listErr := f.client.ListObjectsV2(context.Background(), &s3.ListObjectsV2Input{
		Bucket: aws.String(f.bucket), Prefix: aws.String(prefix), MaxKeys: aws.Int32(1),
	})
	if listErr == nil && len(list.CommonPrefixes)+len(list.Contents) > 0 {
		info = &fileInfo{name: path.Base(name), mode: os.ModeDir | 0755, modTime: time.Now()}
		f.cache.putInfo(key, info)
		return info, nil
	}
	return nil, os.ErrNotExist
}

func (f *FS) Lstat(name string) (os.FileInfo, error) { return f.Stat(name) }

func (f *FS) ReadDir(name string) ([]os.FileInfo, error) {
	name = cleanName(name)
	prefix := f.key(name)
	if prefix != "" {
		prefix = strings.TrimSuffix(prefix, "/") + "/"
	}
	if cached, ok := f.cache.getDir(prefix); ok {
		return cached, nil
	}
	infos := make([]os.FileInfo, 0)
	seen := make(map[string]struct{})
	err := f.listAll(prefix, "/", func(out *s3.ListObjectsV2Output) {
		for _, common := range out.CommonPrefixes {
			full := aws.ToString(common.Prefix)
			base := path.Base(strings.TrimSuffix(full, "/"))
			if base == "" {
				continue
			}
			if _, exists := seen[base]; exists {
				continue
			}
			seen[base] = struct{}{}
			info := &fileInfo{name: base, mode: os.ModeDir | 0755, modTime: time.Now()}
			infos = append(infos, info)
			f.cache.putInfo(strings.TrimSuffix(full, "/"), info)
		}
		for _, object := range out.Contents {
			full := aws.ToString(object.Key)
			rel := strings.TrimPrefix(full, prefix)
			if rel == "" || strings.HasSuffix(rel, "/") {
				continue
			}
			base := path.Base(rel)
			if _, exists := seen[base]; exists {
				continue
			}
			info := &fileInfo{
				name: base, size: aws.ToInt64(object.Size),
				modTime: aws.ToTime(object.LastModified), mode: 0666,
			}
			infos = append(infos, info)
			f.cache.putInfo(full, info)
		}
	})
	if err != nil {
		return nil, err
	}
	sort.Slice(infos, func(i, j int) bool { return infos[i].Name() < infos[j].Name() })
	f.cache.putDir(prefix, infos)
	return infos, nil
}

func (f *FS) MkdirAll(name string, perm os.FileMode) error {
	name = cleanName(name)
	if name == "" {
		return nil
	}
	key := strings.TrimSuffix(f.key(name), "/") + "/"
	_, err := f.client.PutObject(context.Background(), &s3.PutObjectInput{
		Bucket:        aws.String(f.bucket),
		Key:           aws.String(key),
		Body:          bytes.NewReader(nil),
		ContentLength: aws.Int64(0),
	})
	if err == nil {
		f.cache.invalidate()
	}
	return err
}

func (f *FS) Remove(name string) error {
	name = cleanName(name)
	key := strings.TrimSuffix(f.key(name), "/")
	_, err := f.client.DeleteObject(context.Background(), &s3.DeleteObjectInput{
		Bucket: aws.String(f.bucket), Key: aws.String(key),
	})
	if err == nil {
		_, _ = f.client.DeleteObject(context.Background(), &s3.DeleteObjectInput{
			Bucket: aws.String(f.bucket), Key: aws.String(key + "/"),
		})
		f.cache.invalidate()
	}
	return err
}

func (f *FS) Rename(oldpath, newpath string) error {
	oldKey := strings.TrimSuffix(f.key(cleanName(oldpath)), "/")
	newKey := strings.TrimSuffix(f.key(cleanName(newpath)), "/")
	prefix := oldKey + "/"
	keys := make([]string, 0)
	err := f.listAll(prefix, "", func(out *s3.ListObjectsV2Output) {
		for _, object := range out.Contents {
			keys = append(keys, aws.ToString(object.Key))
		}
	})
	if err != nil {
		return err
	}
	if len(keys) > 0 {
		for _, src := range keys {
			dst := newKey + "/" + strings.TrimPrefix(src, prefix)
			if err := f.copyAndDelete(src, dst); err != nil {
				return err
			}
		}
		f.cache.invalidate()
		return nil
	}
	err = f.copyAndDelete(oldKey, newKey)
	if err == nil {
		f.cache.invalidate()
	}
	return err
}

func (f *FS) copyAndDelete(src, dst string) error {
	_, err := f.client.CopyObject(context.Background(), &s3.CopyObjectInput{
		Bucket:     aws.String(f.bucket),
		Key:        aws.String(dst),
		CopySource: aws.String(f.bucket + "/" + src),
	})
	if err != nil {
		return err
	}
	_, err = f.client.DeleteObject(context.Background(), &s3.DeleteObjectInput{
		Bucket: aws.String(f.bucket), Key: aws.String(src),
	})
	return err
}

func (f *FS) headObject(key string) (os.FileInfo, error) {
	if info, ok := f.cache.getInfo(key); ok {
		return info, nil
	}
	out, err := f.client.HeadObject(context.Background(), &s3.HeadObjectInput{
		Bucket: aws.String(f.bucket), Key: aws.String(key),
	})
	if err != nil {
		return nil, err
	}
	info := &fileInfo{
		name: path.Base(key), size: aws.ToInt64(out.ContentLength),
		modTime: aws.ToTime(out.LastModified), mode: 0666,
	}
	f.cache.putInfo(key, info)
	return info, nil
}

func (f *FS) listAll(prefix, delimiter string, consume func(*s3.ListObjectsV2Output)) error {
	var token *string
	for {
		out, err := f.client.ListObjectsV2(context.Background(), &s3.ListObjectsV2Input{
			Bucket:            aws.String(f.bucket),
			Prefix:            aws.String(prefix),
			Delimiter:         aws.String(delimiter),
			ContinuationToken: token,
		})
		if err != nil {
			return err
		}
		consume(out)
		if !aws.ToBool(out.IsTruncated) {
			return nil
		}
		if aws.ToString(out.NextContinuationToken) == "" {
			return fmt.Errorf("S3 returned truncated listing without a continuation token")
		}
		token = out.NextContinuationToken
	}
}

func (f *FS) TempFile(dir, prefix string) (billy.File, error) {
	name := path.Join(cleanName(dir), fmt.Sprintf(".%s-%d", prefix, time.Now().UnixNano()))
	return f.Create(name)
}

func (f *FS) Symlink(string, string) error    { return billy.ErrNotSupported }
func (f *FS) Readlink(string) (string, error) { return "", billy.ErrNotSupported }

func (f *FS) Chmod(string, os.FileMode) error            { return nil }
func (f *FS) Lchown(string, int, int) error              { return nil }
func (f *FS) Chown(string, int, int) error               { return nil }
func (f *FS) Chtimes(string, time.Time, time.Time) error { return nil }

type fileInfo struct {
	name    string
	size    int64
	mode    os.FileMode
	modTime time.Time
}

func (i *fileInfo) Name() string       { return i.name }
func (i *fileInfo) Size() int64        { return i.size }
func (i *fileInfo) Mode() os.FileMode  { return i.mode }
func (i *fileInfo) ModTime() time.Time { return i.modTime }
func (i *fileInfo) IsDir() bool        { return i.mode.IsDir() }
func (i *fileInfo) Sys() any           { return nil }

type File struct {
	fs       *FS
	name     string
	key      string
	data     []byte
	tempFile *os.File
	pos      int64
	size     int64
	writable bool
	append   bool
	dirty    bool
	closed   bool
	modTime  time.Time
	mode     os.FileMode
}

func (f *File) Name() string { return f.name }

func (f *File) currentSize() int64 {
	if f.tempFile != nil || f.remote() {
		return f.size
	}
	return int64(len(f.data))
}

func (f *File) spillToTemp() error {
	if f.tempFile != nil {
		return nil
	}
	tempFile, err := os.CreateTemp("", "go-nfs-s3-*")
	if err != nil {
		return err
	}
	if len(f.data) > 0 {
		if _, err := tempFile.Write(f.data); err != nil {
			_ = tempFile.Close()
			_ = os.Remove(tempFile.Name())
			return err
		}
	}
	f.tempFile = tempFile
	f.size = int64(len(f.data))
	f.data = nil
	return nil
}

func (f *File) Read(p []byte) (int, error) {
	if f.closed {
		return 0, os.ErrClosed
	}
	if len(p) == 0 {
		return 0, nil
	}
	if f.pos >= f.currentSize() {
		return 0, io.EOF
	}
	if f.remote() {
		n, err := f.ReadAt(p, f.pos)
		f.pos += int64(n)
		return n, err
	}
	if f.tempFile != nil {
		n, err := f.tempFile.ReadAt(p, f.pos)
		f.pos += int64(n)
		return n, err
	}
	n := copy(p, f.data[f.pos:])
	f.pos += int64(n)
	return n, nil
}

func (f *File) ReadAt(p []byte, off int64) (int, error) {
	if f.closed {
		return 0, os.ErrClosed
	}
	if off < 0 {
		return 0, syscall.EINVAL
	}
	if len(p) == 0 {
		return 0, nil
	}
	if f.remote() {
		return f.readRemote(p, off)
	}
	if off >= f.currentSize() {
		return 0, io.EOF
	}
	if f.tempFile != nil {
		return f.tempFile.ReadAt(p, off)
	}
	n := copy(p, f.data[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func (f *File) remote() bool {
	return !f.writable && f.tempFile == nil && f.data == nil
}

func (f *File) readRemote(p []byte, off int64) (int, error) {
	if off >= f.size {
		return 0, io.EOF
	}
	length := int64(len(p))
	if remaining := f.size - off; length > remaining {
		length = remaining
	}
	end := off + length - 1
	out, err := f.fs.client.GetObject(context.Background(), &s3.GetObjectInput{
		Bucket: aws.String(f.fs.bucket),
		Key:    aws.String(f.key),
		Range:  aws.String(fmt.Sprintf("bytes=%d-%d", off, end)),
	})
	if err != nil {
		return 0, err
	}
	n, readErr := io.ReadFull(out.Body, p[:length])
	closeErr := out.Body.Close()
	if readErr != nil && !errors.Is(readErr, io.ErrUnexpectedEOF) && !errors.Is(readErr, io.EOF) {
		return n, readErr
	}
	if closeErr != nil {
		return n, closeErr
	}
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func (f *File) Write(p []byte) (int, error) {
	if f.closed {
		return 0, os.ErrClosed
	}
	if !f.writable {
		return 0, os.ErrPermission
	}
	if f.append {
		f.pos = f.currentSize()
	}
	if f.tempFile != nil {
		if _, err := f.tempFile.Seek(f.pos, io.SeekStart); err != nil {
			return 0, err
		}
		n, err := f.tempFile.Write(p)
		f.pos += int64(n)
		if f.pos > f.size {
			f.size = f.pos
		}
		if err == nil && f.size > f.fs.largeFileThreshold && len(f.data) > 0 {
			f.data = nil
		}
		f.dirty = true
		f.modTime = time.Now()
		return n, err
	}
	end := f.pos + int64(len(p))
	if end > int64(len(f.data)) {
		expanded := make([]byte, end)
		copy(expanded, f.data)
		f.data = expanded
	}
	n := copy(f.data[f.pos:], p)
	f.pos += int64(n)
	if int64(len(f.data)) > f.fs.largeFileThreshold {
		if err := f.spillToTemp(); err != nil {
			return n, err
		}
	}
	f.dirty = true
	f.modTime = time.Now()
	return n, nil
}

func (f *File) Seek(offset int64, whence int) (int64, error) {
	var base int64
	switch whence {
	case io.SeekStart:
		base = 0
	case io.SeekCurrent:
		base = f.pos
	case io.SeekEnd:
		base = f.currentSize()
	default:
		return 0, syscall.EINVAL
	}
	next := base + offset
	if next < 0 {
		return 0, syscall.EINVAL
	}
	f.pos = next
	return next, nil
}

func (f *File) Truncate(size int64) error {
	if f.closed {
		return os.ErrClosed
	}
	if !f.writable {
		return os.ErrPermission
	}
	if size < 0 {
		return syscall.EINVAL
	}
	if f.tempFile != nil {
		if err := f.tempFile.Truncate(size); err != nil {
			return err
		}
		f.size = size
		if f.pos > size {
			f.pos = size
		}
		f.dirty = true
		return nil
	}
	if size < int64(len(f.data)) {
		f.data = f.data[:size]
	} else if size > int64(len(f.data)) {
		expanded := make([]byte, size)
		copy(expanded, f.data)
		f.data = expanded
	}
	if int64(len(f.data)) > f.fs.largeFileThreshold {
		if err := f.spillToTemp(); err != nil {
			return err
		}
	}
	f.dirty = true
	return nil
}

func (f *File) Lock() error   { return nil }
func (f *File) Unlock() error { return nil }

func (f *File) Close() error {
	if f.closed {
		return nil
	}
	f.closed = true
	if f.tempFile != nil {
		defer func() {
			_ = os.Remove(f.tempFile.Name())
		}()
	}
	if !f.dirty {
		if f.tempFile != nil {
			_ = f.tempFile.Close()
		}
		return nil
	}
	if f.tempFile != nil {
		defer f.tempFile.Close()
		if _, err := f.tempFile.Seek(0, io.SeekStart); err != nil {
			f.dirty = true
			return err
		}
		if f.size >= f.fs.multipartPartSize {
			err := f.uploadMultipartFromTemp()
			f.dirty = err != nil
			if err == nil {
				f.fs.cache.putInfo(f.key, &fileInfo{
					name: path.Base(f.key), size: f.size, mode: f.mode, modTime: time.Now(),
				})
			}
			f.fs.cache.invalidateDirs()
			return err
		}
		_, err := f.fs.client.PutObject(context.Background(), &s3.PutObjectInput{
			Bucket:        aws.String(f.fs.bucket),
			Key:           aws.String(f.key),
			Body:          io.NewSectionReader(f.tempFile, 0, f.size),
			ContentLength: aws.Int64(f.size),
		})
		f.dirty = err != nil
		if err == nil {
			f.fs.cache.putInfo(f.key, &fileInfo{
				name: path.Base(f.key), size: f.size, mode: f.mode, modTime: time.Now(),
			})
		}
		f.fs.cache.invalidateDirs()
		return err
	}
	_, err := f.fs.client.PutObject(context.Background(), &s3.PutObjectInput{
		Bucket:        aws.String(f.fs.bucket),
		Key:           aws.String(f.key),
		Body:          bytes.NewReader(f.data),
		ContentLength: aws.Int64(int64(len(f.data))),
	})
	f.dirty = err != nil
	if err == nil {
		f.fs.cache.putInfo(f.key, &fileInfo{
			name: path.Base(f.key), size: int64(len(f.data)), mode: f.mode, modTime: time.Now(),
		})
	}
	f.fs.cache.invalidateDirs()
	return err
}

func (f *File) uploadMultipartFromTemp() error {
	ctx := context.Background()
	createOut, err := f.fs.client.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{
		Bucket: aws.String(f.fs.bucket),
		Key:    aws.String(f.key),
	})
	if err != nil {
		return err
	}
	uploadID := aws.ToString(createOut.UploadId)
	partCount := int((f.size + f.fs.multipartPartSize - 1) / f.fs.multipartPartSize)
	completed := make([]types.CompletedPart, partCount)
	workers := min(f.fs.multipartWorkers, partCount)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	jobs := make(chan int, partCount)
	errs := make(chan error, workers)
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for index := range jobs {
				if ctx.Err() != nil {
					return
				}
				offset := int64(index) * f.fs.multipartPartSize
				partSize := min(f.fs.multipartPartSize, f.size-offset)
				partNumber := int32(index + 1)
				uploadOut, uploadErr := f.fs.client.UploadPart(ctx, &s3.UploadPartInput{
					Bucket:        aws.String(f.fs.bucket),
					Key:           aws.String(f.key),
					UploadId:      aws.String(uploadID),
					PartNumber:    aws.Int32(partNumber),
					Body:          io.NewSectionReader(f.tempFile, offset, partSize),
					ContentLength: aws.Int64(partSize),
				})
				if uploadErr != nil {
					select {
					case errs <- uploadErr:
						cancel()
					default:
					}
					return
				}
				completed[index] = types.CompletedPart{
					ETag:       uploadOut.ETag,
					PartNumber: aws.Int32(partNumber),
				}
			}
		}()
	}
	for i := 0; i < partCount; i++ {
		jobs <- i
	}
	close(jobs)
	wg.Wait()
	select {
	case uploadErr := <-errs:
		_, _ = f.fs.client.AbortMultipartUpload(context.Background(), &s3.AbortMultipartUploadInput{
			Bucket:   aws.String(f.fs.bucket),
			Key:      aws.String(f.key),
			UploadId: aws.String(uploadID),
		})
		return uploadErr
	default:
	}
	_, err = f.fs.client.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{
		Bucket:   aws.String(f.fs.bucket),
		Key:      aws.String(f.key),
		UploadId: aws.String(uploadID),
		MultipartUpload: &types.CompletedMultipartUpload{
			Parts: completed,
		},
	})
	if err != nil {
		_, _ = f.fs.client.AbortMultipartUpload(context.Background(), &s3.AbortMultipartUploadInput{
			Bucket:   aws.String(f.fs.bucket),
			Key:      aws.String(f.key),
			UploadId: aws.String(uploadID),
		})
	}
	return err
}

type cacheEntry struct {
	info      os.FileInfo
	expiresAt time.Time
}

type dirCacheEntry struct {
	infos     []os.FileInfo
	expiresAt time.Time
}

type metadataCache struct {
	mu   sync.RWMutex
	ttl  time.Duration
	info map[string]cacheEntry
	dirs map[string]dirCacheEntry
}

func newMetadataCache(ttl time.Duration) *metadataCache {
	return &metadataCache{
		ttl:  ttl,
		info: make(map[string]cacheEntry),
		dirs: make(map[string]dirCacheEntry),
	}
}

func (c *metadataCache) getInfo(key string) (os.FileInfo, bool) {
	if c.ttl <= 0 {
		return nil, false
	}
	c.mu.RLock()
	entry, ok := c.info[key]
	c.mu.RUnlock()
	if !ok || time.Now().After(entry.expiresAt) {
		return nil, false
	}
	return entry.info, true
}

func (c *metadataCache) putInfo(key string, info os.FileInfo) {
	if c.ttl <= 0 {
		return
	}
	c.mu.Lock()
	if _, exists := c.info[key]; !exists && len(c.info) >= maxMetadataCacheEntries {
		for oldKey := range c.info {
			delete(c.info, oldKey)
			break
		}
	}
	c.info[key] = cacheEntry{info: info, expiresAt: time.Now().Add(c.ttl)}
	c.mu.Unlock()
}

func (c *metadataCache) getDir(key string) ([]os.FileInfo, bool) {
	if c.ttl <= 0 {
		return nil, false
	}
	c.mu.RLock()
	entry, ok := c.dirs[key]
	c.mu.RUnlock()
	if !ok || time.Now().After(entry.expiresAt) {
		return nil, false
	}
	return append([]os.FileInfo(nil), entry.infos...), true
}

func (c *metadataCache) putDir(key string, infos []os.FileInfo) {
	if c.ttl <= 0 {
		return
	}
	c.mu.Lock()
	if _, exists := c.dirs[key]; !exists && len(c.dirs) >= maxMetadataCacheEntries {
		for oldKey := range c.dirs {
			delete(c.dirs, oldKey)
			break
		}
	}
	c.dirs[key] = dirCacheEntry{
		infos: append([]os.FileInfo(nil), infos...), expiresAt: time.Now().Add(c.ttl),
	}
	c.mu.Unlock()
}

func (c *metadataCache) invalidateDirs() {
	c.mu.Lock()
	clear(c.dirs)
	c.mu.Unlock()
}

func (c *metadataCache) invalidate() {
	c.mu.Lock()
	clear(c.info)
	clear(c.dirs)
	c.mu.Unlock()
}

func ParseBytes(value string, fallback int64) int64 {
	if value == "" {
		return fallback
	}
	trimmed := strings.TrimSpace(strings.ToUpper(value))
	multiplier := int64(1)
	for _, unit := range []struct {
		suffix string
		mul    int64
	}{
		{"KB", 1024},
		{"MB", 1024 * 1024},
		{"GB", 1024 * 1024 * 1024},
		{"B", 1},
	} {
		if strings.HasSuffix(trimmed, unit.suffix) {
			trimmed = strings.TrimSpace(strings.TrimSuffix(trimmed, unit.suffix))
			multiplier = unit.mul
			break
		}
	}
	number, err := strconv.ParseInt(trimmed, 10, 64)
	if err != nil || number <= 0 {
		return fallback
	}
	result := number * multiplier
	if result <= 0 {
		return fallback
	}
	return result
}

func IsNotFound(err error) bool {
	if err == nil {
		return false
	}
	var noSuchKey *types.NoSuchKey
	return errors.As(err, &noSuchKey)
}

var _ billy.Filesystem = (*FS)(nil)
var _ billy.Change = (*FS)(nil)
var _ billy.File = (*File)(nil)
