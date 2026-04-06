# vfs

[![Test](https://github.com/natlownes/vfs/actions/workflows/test.yml/badge.svg)](https://github.com/natlownes/vfs/actions/workflows/test.yml)

A virtual filesystem abstraction for Go. Provides a common `FileSystem` interface with interchangeable backends: local disk, in-memory, and Amazon S3.

## Install

```
go get github.com/natlownes/vfs
```

The S3 backend is in a separate package:

```
go get github.com/natlownes/vfs/s3fs
```

## Usage

All backends implement the same interface:

```go
type FileSystem interface {
    Open(name string) (ReadSeekCloser, error)
    Create(path string) (io.WriteCloser, error)
    Copy(destinationPath string, source io.Reader) error
    Move(sourcePath, destinationPath string) error
    Remove(path string) error
    Stat(path string) (os.FileInfo, error)
    Readdir(path string) ([]os.FileInfo, error)
    Mkdir(path string) error
    URL() *url.URL
}
```

### Local filesystem

```go
fs, err := vfs.OS("/path/to/root")
```

### In-memory filesystem

Useful for tests. Build a tree with `Dir` and `File` helpers:

```go
fs := vfs.Mem(
    vfs.Dir("images",
        vfs.File("logo.png", logoBytes),
    ),
    vfs.File("config.json", configBytes),
)
```

### S3

```go
sess := session.Must(session.NewSession())
fs := s3fs.New(sess, "my-bucket")

// With a canned ACL:
fs := s3fs.New(sess, "my-bucket", s3fs.ACL("public-read"))
```

### Scoping to a subdirectory

`Subtree` wraps any `FileSystem` and scopes all operations to a subdirectory:

```go
sub, err := vfs.Subtree(fs, "/uploads")
```

### Utilities

```go
// Recursive mkdir
vfs.MkdirAll(fs, "/a/b/c")

// Walk a filesystem
vfs.Walk(fs, func(fs vfs.FileSystem, info os.FileInfo, err error) error {
    fmt.Println(info.Name())
    return nil
})
```

## Development

Tests run in Docker:

```bash
bash run.sh test          # run all tests
bash run.sh test -v       # verbose
bash run.sh shell         # open a shell in the container
bash run.sh tidy          # update go.mod and go.sum
```
