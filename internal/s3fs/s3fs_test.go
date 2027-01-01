package s3fs

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

type memoryS3 struct {
	objects         map[string][]byte
	uploads         map[string]*multipartUpload
	uploadIDCounter int
	multipartCount  int
	headCount       int
	getCount        int
	listCount       int
	getRanges       []string
	uploading       int
	maxUploading    int
	uploadDelay     time.Duration
	mu              sync.Mutex
}

type multipartUpload struct {
	key   string
	parts map[int32][]byte
}

type pagedS3 struct {
	*memoryS3
	pageSize  int
	listCalls int
}

func (p *pagedS3) ListObjectsV2(_ context.Context, input *s3.ListObjectsV2Input, _ ...func(*s3.Options)) (*s3.ListObjectsV2Output, error) {
	p.listCalls++
	prefix := aws.ToString(input.Prefix)
	keys := make([]string, 0)
	for key := range p.objects {
		if strings.HasPrefix(key, prefix) {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	offset, err := strconv.Atoi(aws.ToString(input.ContinuationToken))
	if err != nil {
		offset = 0
	}
	end := min(offset+p.pageSize, len(keys))
	out := &s3.ListObjectsV2Output{}
	for _, key := range keys[offset:end] {
		out.Contents = append(out.Contents, types.Object{
			Key: aws.String(key), Size: aws.Int64(int64(len(p.objects[key]))),
		})
	}
	if end < len(keys) {
		out.IsTruncated = aws.Bool(true)
		out.NextContinuationToken = aws.String(strconv.Itoa(end))
	}
	return out, nil
}

func (m *memoryS3) GetObject(_ context.Context, input *s3.GetObjectInput, _ ...func(*s3.Options)) (*s3.GetObjectOutput, error) {
	m.mu.Lock()
	m.getCount++
	m.getRanges = append(m.getRanges, aws.ToString(input.Range))
	data, ok := m.objects[aws.ToString(input.Key)]
	m.mu.Unlock()
	if !ok {
		return nil, &types.NoSuchKey{}
	}
	if value := aws.ToString(input.Range); value != "" {
		parts := strings.SplitN(strings.TrimPrefix(value, "bytes="), "-", 2)
		start, startErr := strconv.ParseInt(parts[0], 10, 64)
		end, endErr := strconv.ParseInt(parts[1], 10, 64)
		if startErr != nil || endErr != nil || start >= int64(len(data)) {
			return nil, errors.New("invalid range")
		}
		if end >= int64(len(data)) {
			end = int64(len(data)) - 1
		}
		data = data[start : end+1]
	}
	return &s3.GetObjectOutput{Body: io.NopCloser(bytes.NewReader(data))}, nil
}

func (m *memoryS3) PutObject(_ context.Context, input *s3.PutObjectInput, _ ...func(*s3.Options)) (*s3.PutObjectOutput, error) {
	data, err := io.ReadAll(input.Body)
	if err != nil {
		return nil, err
	}
	m.mu.Lock()
	m.objects[aws.ToString(input.Key)] = data
	m.mu.Unlock()
	return &s3.PutObjectOutput{}, nil
}

func (m *memoryS3) DeleteObject(_ context.Context, input *s3.DeleteObjectInput, _ ...func(*s3.Options)) (*s3.DeleteObjectOutput, error) {
	m.mu.Lock()
	delete(m.objects, aws.ToString(input.Key))
	m.mu.Unlock()
	return &s3.DeleteObjectOutput{}, nil
}

func (m *memoryS3) HeadObject(_ context.Context, input *s3.HeadObjectInput, _ ...func(*s3.Options)) (*s3.HeadObjectOutput, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.headCount++
	data, ok := m.objects[aws.ToString(input.Key)]
	if !ok {
		return nil, &types.NoSuchKey{}
	}
	size := int64(len(data))
	return &s3.HeadObjectOutput{ContentLength: aws.Int64(size)}, nil
}

func (m *memoryS3) ListObjectsV2(_ context.Context, input *s3.ListObjectsV2Input, _ ...func(*s3.Options)) (*s3.ListObjectsV2Output, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.listCount++
	prefix := aws.ToString(input.Prefix)
	delimiter := aws.ToString(input.Delimiter)
	out := &s3.ListObjectsV2Output{}
	common := make(map[string]struct{})
	for key, data := range m.objects {
		if len(key) < len(prefix) || key[:len(prefix)] != prefix {
			continue
		}
		rest := key[len(prefix):]
		if delimiter != "" && bytes.Contains([]byte(rest), []byte(delimiter)) {
			name := rest[:bytes.Index([]byte(rest), []byte(delimiter))+1]
			common[prefix+name] = struct{}{}
			continue
		}
		size := int64(len(data))
		out.Contents = append(out.Contents, types.Object{Key: aws.String(key), Size: aws.Int64(size)})
	}
	for commonPrefix := range common {
		out.CommonPrefixes = append(out.CommonPrefixes, types.CommonPrefix{Prefix: aws.String(commonPrefix)})
	}
	return out, nil
}

func (m *memoryS3) CopyObject(_ context.Context, input *s3.CopyObjectInput, _ ...func(*s3.Options)) (*s3.CopyObjectOutput, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	source := aws.ToString(input.CopySource)
	bucketSeparator := bytes.IndexByte([]byte(source), '/')
	if bucketSeparator >= 0 {
		source = source[bucketSeparator+1:]
	}
	m.objects[aws.ToString(input.Key)] = append([]byte(nil), m.objects[source]...)
	return &s3.CopyObjectOutput{}, nil
}

func (m *memoryS3) CreateMultipartUpload(_ context.Context, input *s3.CreateMultipartUploadInput, _ ...func(*s3.Options)) (*s3.CreateMultipartUploadOutput, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.uploads == nil {
		m.uploads = make(map[string]*multipartUpload)
	}
	m.uploadIDCounter++
	uploadID := "upload-" + strconv.Itoa(m.uploadIDCounter)
	m.uploads[uploadID] = &multipartUpload{
		key:   aws.ToString(input.Key),
		parts: make(map[int32][]byte),
	}
	return &s3.CreateMultipartUploadOutput{UploadId: aws.String(uploadID)}, nil
}

func (m *memoryS3) UploadPart(_ context.Context, input *s3.UploadPartInput, _ ...func(*s3.Options)) (*s3.UploadPartOutput, error) {
	m.mu.Lock()
	m.uploading++
	if m.uploading > m.maxUploading {
		m.maxUploading = m.uploading
	}
	delay := m.uploadDelay
	m.mu.Unlock()
	if delay > 0 {
		time.Sleep(delay)
	}
	data, err := io.ReadAll(input.Body)
	m.mu.Lock()
	defer m.mu.Unlock()
	m.uploading--
	if err != nil {
		return nil, err
	}
	upload := m.uploads[aws.ToString(input.UploadId)]
	upload.parts[aws.ToInt32(input.PartNumber)] = data
	m.multipartCount++
	return &s3.UploadPartOutput{ETag: aws.String("etag")}, nil
}

func (m *memoryS3) CompleteMultipartUpload(_ context.Context, input *s3.CompleteMultipartUploadInput, _ ...func(*s3.Options)) (*s3.CompleteMultipartUploadOutput, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	upload := m.uploads[aws.ToString(input.UploadId)]
	partNumbers := make([]int, 0, len(upload.parts))
	for num := range upload.parts {
		partNumbers = append(partNumbers, int(num))
	}
	sort.Ints(partNumbers)
	var merged []byte
	for _, num := range partNumbers {
		merged = append(merged, upload.parts[int32(num)]...)
	}
	m.objects[upload.key] = merged
	delete(m.uploads, aws.ToString(input.UploadId))
	return &s3.CompleteMultipartUploadOutput{}, nil
}

func (m *memoryS3) AbortMultipartUpload(_ context.Context, input *s3.AbortMultipartUploadInput, _ ...func(*s3.Options)) (*s3.AbortMultipartUploadOutput, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.uploads, aws.ToString(input.UploadId))
	return &s3.AbortMultipartUploadOutput{}, nil
}

func TestCreateWriteReadAndStat(t *testing.T) {
	store := &memoryS3{objects: make(map[string][]byte)}
	fs, err := New(store, Config{Bucket: "test", Prefix: "exports"})
	if err != nil {
		t.Fatal(err)
	}

	file, err := fs.Create("hello.txt")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.Write([]byte("hello")); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}

	info, err := fs.Stat("hello.txt")
	if err != nil {
		t.Fatal(err)
	}
	if info.Name() != "hello.txt" || info.Size() != 5 {
		t.Fatalf("unexpected file info: name=%q size=%d", info.Name(), info.Size())
	}

	readFile, err := fs.Open("hello.txt")
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(readFile)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "hello" {
		t.Fatalf("got %q", data)
	}
}

func TestMkdirAndReadDir(t *testing.T) {
	store := &memoryS3{objects: map[string][]byte{
		"exports/docs/a.txt": []byte("a"),
	}}
	fs, err := New(store, Config{Bucket: "test", Prefix: "exports"})
	if err != nil {
		t.Fatal(err)
	}

	infos, err := fs.ReadDir("/")
	if err != nil {
		t.Fatal(err)
	}
	if len(infos) != 1 || infos[0].Name() != "docs" || !infos[0].IsDir() {
		t.Fatalf("unexpected directory entries: %#v", infos)
	}
}

func TestLargeFileUsesMultipartUpload(t *testing.T) {
	store := &memoryS3{objects: make(map[string][]byte)}
	fs, err := New(store, Config{
		Bucket:             "test",
		Prefix:             "exports",
		LargeFileThreshold: 16,
		MultipartPartSize:  5 * 1024 * 1024,
		MultipartWorkers:   2,
	})
	if err != nil {
		t.Fatal(err)
	}
	file, err := fs.Create("large.bin")
	if err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("x"), 6*1024*1024)
	if _, err := file.Write(payload); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	if store.multipartCount == 0 {
		t.Fatalf("expected multipart upload to be used")
	}
	if got := len(store.objects["exports/large.bin"]); got != len(payload) {
		t.Fatalf("unexpected uploaded size=%d", got)
	}
}

func TestReadOnlyOpenUsesRangeReads(t *testing.T) {
	store := &memoryS3{objects: map[string][]byte{
		"exports/file.txt": []byte("0123456789"),
	}}
	fs, err := New(store, Config{Bucket: "test", Prefix: "exports"})
	if err != nil {
		t.Fatal(err)
	}

	file, err := fs.Open("file.txt")
	if err != nil {
		t.Fatal(err)
	}
	if store.getCount != 0 {
		t.Fatalf("Open downloaded the object: GET count=%d", store.getCount)
	}
	buf := make([]byte, 3)
	n, err := file.ReadAt(buf, 4)
	if err != nil {
		t.Fatal(err)
	}
	if n != 3 || string(buf) != "456" {
		t.Fatalf("unexpected range read: n=%d data=%q", n, buf)
	}
	if len(store.getRanges) != 1 || store.getRanges[0] != "bytes=4-6" {
		t.Fatalf("unexpected ranges: %#v", store.getRanges)
	}
}

func TestMetadataCacheAvoidsRepeatedS3Requests(t *testing.T) {
	store := &memoryS3{objects: map[string][]byte{
		"exports/docs/a.txt": []byte("a"),
	}}
	fs, err := New(store, Config{
		Bucket: "test", Prefix: "exports", MetadataCacheTTL: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}

	for range 2 {
		if _, err := fs.Stat("docs/a.txt"); err != nil {
			t.Fatal(err)
		}
		if _, err := fs.ReadDir("docs"); err != nil {
			t.Fatal(err)
		}
	}
	if store.headCount != 1 {
		t.Fatalf("expected one HEAD request, got %d", store.headCount)
	}
	if store.listCount != 1 {
		t.Fatalf("expected one LIST request, got %d", store.listCount)
	}
}

func TestReadDirConsumesAllS3Pages(t *testing.T) {
	paged := &pagedS3{
		memoryS3: &memoryS3{objects: map[string][]byte{
			"exports/a.txt": []byte("a"),
			"exports/b.txt": []byte("b"),
			"exports/c.txt": []byte("c"),
		}},
		pageSize: 1,
	}
	fs, err := New(paged, Config{Bucket: "test", Prefix: "exports"})
	if err != nil {
		t.Fatal(err)
	}

	infos, err := fs.ReadDir("/")
	if err != nil {
		t.Fatal(err)
	}
	if len(infos) != 3 {
		t.Fatalf("expected three entries, got %d", len(infos))
	}
	if paged.listCalls != 3 {
		t.Fatalf("expected three paginated LIST requests, got %d", paged.listCalls)
	}
}

func TestMultipartUploadRunsConcurrently(t *testing.T) {
	store := &memoryS3{
		objects:     make(map[string][]byte),
		uploadDelay: 20 * time.Millisecond,
	}
	fs, err := New(store, Config{
		Bucket:             "test",
		LargeFileThreshold: 1,
		MultipartPartSize:  5 * 1024 * 1024,
		MultipartWorkers:   2,
	})
	if err != nil {
		t.Fatal(err)
	}
	file, err := fs.Create("parallel.bin")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.Write(make([]byte, 11*1024*1024)); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	if store.maxUploading < 2 {
		t.Fatalf("multipart uploads were not concurrent: max=%d", store.maxUploading)
	}
}
