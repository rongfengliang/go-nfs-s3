package s3fs

import (
	"bytes"
	"context"
	"io"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

type memoryS3 struct {
	objects map[string][]byte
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
