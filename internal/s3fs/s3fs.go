package s3fs

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"path"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/go-git/go-billy/v5"
)

type Config struct {
	Bucket string
	Prefix string
}

type S3Client interface {
	GetObject(context.Context, *s3.GetObjectInput, ...func(*s3.Options)) (*s3.GetObjectOutput, error)
	PutObject(context.Context, *s3.PutObjectInput, ...func(*s3.Options)) (*s3.PutObjectOutput, error)
	DeleteObject(context.Context, *s3.DeleteObjectInput, ...func(*s3.Options)) (*s3.DeleteObjectOutput, error)
	HeadObject(context.Context, *s3.HeadObjectInput, ...func(*s3.Options)) (*s3.HeadObjectOutput, error)
	ListObjectsV2(context.Context, *s3.ListObjectsV2Input, ...func(*s3.Options)) (*s3.ListObjectsV2Output, error)
	CopyObject(context.Context, *s3.CopyObjectInput, ...func(*s3.Options)) (*s3.CopyObjectOutput, error)
}

type FS struct {
	client S3Client
	bucket string
	prefix string
	root   string
	mu     sync.Mutex
}

func New(client S3Client, cfg Config) (*FS, error) {
	if cfg.Bucket == "" {
		return nil, fmt.Errorf("S3 bucket is required")
	}
	return &FS{
		client: client,
		bucket: cfg.Bucket,
		prefix: strings.Trim(strings.TrimSpace(cfg.Prefix), "/"),
		root:   "/",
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
		client: f.client,
		bucket: f.bucket,
		prefix: prefix,
		root:   "/" + name,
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
		file.data = []byte{}
		file.dirty = true
	} else {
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
			file.modTime = aws.ToTime(out.LastModified)
			if file.append {
				file.pos = int64(len(data))
			}
			return file, nil
		}
		if flag&os.O_CREATE == 0 {
			return nil, os.ErrNotExist
		}
		file.data = []byte{}
		file.dirty = true
	}
	return file, nil
}

func (f *FS) Stat(name string) (os.FileInfo, error) {
	name = cleanName(name)
	if name == "" {
		return &fileInfo{name: "/", mode: os.ModeDir | 0755, modTime: time.Now()}, nil
	}
	key := f.key(name)
	out, err := f.client.HeadObject(context.Background(), &s3.HeadObjectInput{
		Bucket: aws.String(f.bucket), Key: aws.String(key),
	})
	if err == nil {
		return &fileInfo{name: path.Base(name), size: aws.ToInt64(out.ContentLength), modTime: aws.ToTime(out.LastModified), mode: 0666}, nil
	}
	prefix := strings.TrimSuffix(key, "/") + "/"
	list, listErr := f.client.ListObjectsV2(context.Background(), &s3.ListObjectsV2Input{
		Bucket: aws.String(f.bucket), Prefix: aws.String(prefix), MaxKeys: aws.Int32(1),
	})
	if listErr == nil && len(list.CommonPrefixes)+len(list.Contents) > 0 {
		return &fileInfo{name: path.Base(name), mode: os.ModeDir | 0755, modTime: time.Now()}, nil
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
	out, err := f.client.ListObjectsV2(context.Background(), &s3.ListObjectsV2Input{
		Bucket: aws.String(f.bucket), Prefix: aws.String(prefix), Delimiter: aws.String("/"),
	})
	if err != nil {
		return nil, err
	}
	infos := make([]os.FileInfo, 0)
	seen := make(map[string]struct{})
	for _, common := range out.CommonPrefixes {
		full := aws.ToString(common.Prefix)
		base := path.Base(strings.TrimSuffix(full, "/"))
		if base == "" {
			continue
		}
		seen[base] = struct{}{}
		infos = append(infos, &fileInfo{name: base, mode: os.ModeDir | 0755, modTime: time.Now()})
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
		infos = append(infos, &fileInfo{name: base, size: aws.ToInt64(object.Size), modTime: aws.ToTime(object.LastModified), mode: 0666})
	}
	sort.Slice(infos, func(i, j int) bool { return infos[i].Name() < infos[j].Name() })
	return infos, nil
}

func (f *FS) MkdirAll(name string, perm os.FileMode) error {
	name = cleanName(name)
	if name == "" {
		return nil
	}
	key := strings.TrimSuffix(f.key(name), "/") + "/"
	_, err := f.client.PutObject(context.Background(), &s3.PutObjectInput{
		Bucket: aws.String(f.bucket), Key: aws.String(key), Body: bytes.NewReader(nil),
	})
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
	}
	return err
}

func (f *FS) Rename(oldpath, newpath string) error {
	oldKey := strings.TrimSuffix(f.key(cleanName(oldpath)), "/")
	newKey := strings.TrimSuffix(f.key(cleanName(newpath)), "/")
	prefix := oldKey + "/"
	list, err := f.client.ListObjectsV2(context.Background(), &s3.ListObjectsV2Input{
		Bucket: aws.String(f.bucket), Prefix: aws.String(prefix),
	})
	if err == nil && len(list.Contents) > 0 {
		for _, object := range list.Contents {
			src := aws.ToString(object.Key)
			dst := newKey + "/" + strings.TrimPrefix(src, prefix)
			if err := f.copyAndDelete(src, dst); err != nil {
				return err
			}
		}
		return nil
	}
	return f.copyAndDelete(oldKey, newKey)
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
	pos      int64
	writable bool
	append   bool
	dirty    bool
	closed   bool
	modTime  time.Time
	mode     os.FileMode
}

func (f *File) Name() string { return f.name }

func (f *File) Read(p []byte) (int, error) {
	if f.closed {
		return 0, os.ErrClosed
	}
	if f.pos >= int64(len(f.data)) {
		return 0, io.EOF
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
	n := copy(p, f.data[off:])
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
		f.pos = int64(len(f.data))
	}
	end := f.pos + int64(len(p))
	if end > int64(len(f.data)) {
		expanded := make([]byte, end)
		copy(expanded, f.data)
		f.data = expanded
	}
	n := copy(f.data[f.pos:], p)
	f.pos += int64(n)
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
		base = int64(len(f.data))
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
	if size < int64(len(f.data)) {
		f.data = f.data[:size]
	} else if size > int64(len(f.data)) {
		expanded := make([]byte, size)
		copy(expanded, f.data)
		f.data = expanded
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
	if !f.dirty {
		return nil
	}
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	_, err := f.fs.client.PutObject(context.Background(), &s3.PutObjectInput{
		Bucket: aws.String(f.fs.bucket),
		Key:    aws.String(f.key),
		Body:   bytes.NewReader(f.data),
	})
	f.dirty = err != nil
	return err
}

var _ billy.Filesystem = (*FS)(nil)
var _ billy.Change = (*FS)(nil)
var _ billy.File = (*File)(nil)
