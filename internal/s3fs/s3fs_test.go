package s3fs

import (
	"bytes"
	"context"
	"io"
	"sort"
	"strconv"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

type memoryS3 struct {
	objects         map[string][]byte
	uploads         map[string]*multipartUpload
	uploadIDCounter int
	multipartCount  int
}

type multipartUpload struct {
	key   string
	parts map[int32][]byte
}

func (m *memoryS3) GetObject(_ context.Context, input *s3.GetObjectInput, _ ...func(*s3.Options)) (*s3.GetObjectOutput, error) {
	data, ok := m.objects[aws.ToString(input.Key)]
	if !ok {
		return nil, &types.NoSuchKey{}
	}
	return &s3.GetObjectOutput{Body: io.NopCloser(bytes.NewReader(data))}, nil
}

func (m *memoryS3) PutObject(_ context.Context, input *s3.PutObjectInput, _ ...func(*s3.Options)) (*s3.PutObjectOutput, error) {
	data, err := io.ReadAll(input.Body)
	if err != nil {
		return nil, err
	}
	m.objects[aws.ToString(input.Key)] = data
	return &s3.PutObjectOutput{}, nil
}

func (m *memoryS3) DeleteObject(_ context.Context, input *s3.DeleteObjectInput, _ ...func(*s3.Options)) (*s3.DeleteObjectOutput, error) {
	delete(m.objects, aws.ToString(input.Key))
	return &s3.DeleteObjectOutput{}, nil
}

func (m *memoryS3) HeadObject(_ context.Context, input *s3.HeadObjectInput, _ ...func(*s3.Options)) (*s3.HeadObjectOutput, error) {
	data, ok := m.objects[aws.ToString(input.Key)]
	if !ok {
		return nil, &types.NoSuchKey{}
	}
	size := int64(len(data))
	return &s3.HeadObjectOutput{ContentLength: aws.Int64(size)}, nil
}

func (m *memoryS3) ListObjectsV2(_ context.Context, input *s3.ListObjectsV2Input, _ ...func(*s3.Options)) (*s3.ListObjectsV2Output, error) {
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
	source := aws.ToString(input.CopySource)
	bucketSeparator := bytes.IndexByte([]byte(source), '/')
	if bucketSeparator >= 0 {
		source = source[bucketSeparator+1:]
	}
	m.objects[aws.ToString(input.Key)] = append([]byte(nil), m.objects[source]...)
	return &s3.CopyObjectOutput{}, nil
}

func (m *memoryS3) CreateMultipartUpload(_ context.Context, input *s3.CreateMultipartUploadInput, _ ...func(*s3.Options)) (*s3.CreateMultipartUploadOutput, error) {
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
	data, err := io.ReadAll(input.Body)
	if err != nil {
		return nil, err
	}
	upload := m.uploads[aws.ToString(input.UploadId)]
	upload.parts[aws.ToInt32(input.PartNumber)] = data
	m.multipartCount++
	return &s3.UploadPartOutput{ETag: aws.String("etag")}, nil
}

func (m *memoryS3) CompleteMultipartUpload(_ context.Context, input *s3.CompleteMultipartUploadInput, _ ...func(*s3.Options)) (*s3.CompleteMultipartUploadOutput, error) {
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
