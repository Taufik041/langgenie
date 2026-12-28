package httpapi

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"os"
	"strconv"
	"time"
)

const (
	maxAudio      = 25 << 20
	maxForm       = maxAudio + 1<<20 // room for the other fields and the multipart framing
	maxField      = 4 << 10
	uploadTimeout = 5 * time.Minute
)

// apiError is a refusal with a documented code.
type apiError struct {
	status        int
	code, message string
}

func (e *apiError) Error() string { return e.code }

var (
	errNotMultipart = &apiError{400, "invalid_request", "Request body must be multipart/form-data."}
	errMissingFile  = &apiError{400, "missing_file", "Attach audio as the `file` field."}
	errTooLarge     = &apiError{413, "file_too_large", "Audio must be 25 MB or smaller."}
)

type upload struct {
	path   string // temp file; remove() deletes it
	size   int64
	sha256 []byte
	fields map[string]string
}

func (u *upload) remove() {
	if u.path != "" {
		_ = os.Remove(u.path)
	}
}

// receive reads the form, writing the file to a temp file so memory use doesn't depend on its size.
// The caller removes the upload, also when there's an error.
func receive(w http.ResponseWriter, r *http.Request) (*upload, error) {
	u := &upload{fields: map[string]string{}}
	if t, _, err := mime.ParseMediaType(r.Header.Get("Content-Type")); err != nil || t != "multipart/form-data" {
		return u, errNotMultipart
	}
	// a slow upload may take minutes; one that never ends may not
	_ = http.NewResponseController(w).SetReadDeadline(time.Now().Add(uploadTimeout))
	body := r.Body
	r.Body = http.MaxBytesReader(w, body, maxForm)
	err := u.read(r)
	var tooLong *http.MaxBytesError
	if errors.As(err, &tooLong) {
		err = errTooLarge
	}
	if errors.Is(err, errTooLarge) {
		// closing with much unread data resets the connection, and the client never sees the 413
		_, _ = io.CopyN(io.Discard, body, maxForm)
	}
	return u, err
}

func (u *upload) read(r *http.Request) error {
	form, err := r.MultipartReader()
	if err != nil {
		return errNotMultipart
	}
	for {
		part, err := form.NextPart()
		if err == io.EOF {
			break
		}
		if err != nil {
			return formError(err)
		}
		if part.FormName() != "file" {
			value, err := io.ReadAll(io.LimitReader(part, maxField+1))
			if err != nil {
				return formError(err)
			}
			if len(value) > maxField {
				return &apiError{400, "invalid_request", "A form field is too long."}
			}
			u.fields[part.FormName()] = string(value)
			continue
		}
		if u.path != "" {
			return &apiError{400, "invalid_request", "Send one `file` per request."}
		}
		if part.FileName() == "" {
			return errMissingFile
		}
		if err := u.save(part); err != nil {
			return err
		}
	}
	if u.path == "" || u.size == 0 {
		return errMissingFile
	}
	return nil
}

// formError keeps "too large", and calls any other trouble reading the form a bad request.
func formError(err error) error {
	var tooLong *http.MaxBytesError
	if errors.As(err, &tooLong) {
		return err
	}
	return errNotMultipart
}

type diskError struct{ error }

func (u *upload) save(part io.Reader) error {
	f, err := os.CreateTemp("", "langgenie-upload-*")
	if err != nil {
		return diskError{err}
	}
	defer f.Close()
	u.path = f.Name()
	hash := sha256.New()
	in := &readErr{r: io.LimitReader(part, maxAudio+1)}
	u.size, err = io.Copy(io.MultiWriter(f, hash), in)
	if in.err != nil {
		return formError(in.err)
	}
	if err != nil {
		return diskError{err}
	}
	if u.size > maxAudio {
		return errTooLarge
	}
	u.sha256 = hash.Sum(nil)
	return nil
}

// readErr remembers a read error, so a failed copy can be told apart: the client, or our disk.
type readErr struct {
	r   io.Reader
	err error
}

func (r *readErr) Read(p []byte) (int, error) {
	n, err := r.r.Read(p)
	if err != nil && err != io.EOF {
		r.err = err
	}
	return n, err
}

func (u *upload) boolean(name string) (bool, error) {
	v, ok := u.fields[name]
	if !ok || v == "" {
		return false, nil
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return false, &apiError{400, "invalid_request", fmt.Sprintf("`%s` must be true or false.", name)}
	}
	return b, nil
}
