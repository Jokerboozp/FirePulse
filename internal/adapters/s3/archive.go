package s3

import (
	"context"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"io"
	"iot-platform/internal/config"
)

type Archive struct{ client *minio.Client }

const bucket = "firepulse"

func Open(ctx context.Context, p config.Plane) (*Archive, error) {
	c, e := minio.New(p.S3Endpoint, &minio.Options{Creds: credentials.NewStaticV4(p.S3Key, p.S3Secret, ""), Secure: p.S3SSL})
	if e != nil {
		return nil, e
	}
	ok, e := c.BucketExists(ctx, bucket)
	if e != nil {
		return nil, e
	}
	if !ok {
		if e = c.MakeBucket(ctx, bucket, minio.MakeBucketOptions{}); e != nil {
			if exists, _ := c.BucketExists(ctx, bucket); !exists {
				return nil, e
			}
		}
	}
	return &Archive{c}, nil
}
func (a *Archive) PutObject(ctx context.Context, b, k string, r io.Reader, n int64, mime string) (string, error) {
	_, e := a.client.PutObject(ctx, bucket, b+"/"+k, r, n, minio.PutObjectOptions{ContentType: mime})
	if e != nil {
		return "", e
	}
	return "s3://" + bucket + "/" + b + "/" + k, nil
}
func (a *Archive) GetObject(ctx context.Context, b, k string) (io.ReadCloser, error) {
	o, e := a.client.GetObject(ctx, bucket, b+"/"+k, minio.GetObjectOptions{})
	if e != nil {
		return nil, e
	}
	if _, e = o.Stat(); e != nil {
		o.Close()
		return nil, e
	}
	return o, nil
}
func (a *Archive) DeleteObject(ctx context.Context, b, k string) error {
	return a.client.RemoveObject(ctx, bucket, b+"/"+k, minio.RemoveObjectOptions{})
}
func (a *Archive) Health(ctx context.Context) error {
	_, e := a.client.StatObject(ctx, bucket, "health", minio.StatObjectOptions{})
	if minio.ToErrorResponse(e).Code == "NoSuchKey" {
		return nil
	}
	return e
}
