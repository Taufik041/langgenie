// Package config reads the gateway's settings from the environment.
package config

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"time"
)

type Config struct {
	ListenAddr     string        // LISTEN_ADDR
	OpsAddr        string        // OPS_ADDR: health and metrics
	DatabaseURL    string        // DATABASE_URL
	BusURL         string        // BUS_URL
	InternalToken  string        // INTERNAL_TOKEN: shared with the web server, guards /app/v1
	S3Endpoint     string        // S3_ENDPOINT: where the gateway reaches object storage
	S3SignEndpoint string        // S3_SIGN_ENDPOINT: where workers reach it; signed URLs name this host
	S3AccessKey    string        // S3_ACCESS_KEY
	S3SecretKey    string        // S3_SECRET_KEY
	S3Bucket       string        // S3_BUCKET
	S3Region       string        // S3_REGION
	WaitTimeout    time.Duration // WAIT_TIMEOUT_SECONDS: how long a synchronous request waits
}

func FromEnv() (Config, error) {
	c := Config{
		ListenAddr:    envOr("LISTEN_ADDR", ":8080"),
		OpsAddr:       envOr("OPS_ADDR", ":9090"),
		DatabaseURL:   os.Getenv("DATABASE_URL"),
		BusURL:        os.Getenv("BUS_URL"),
		InternalToken: os.Getenv("INTERNAL_TOKEN"),
		S3Endpoint:    os.Getenv("S3_ENDPOINT"),
		S3AccessKey:   os.Getenv("S3_ACCESS_KEY"),
		S3SecretKey:   os.Getenv("S3_SECRET_KEY"),
		S3Bucket:      envOr("S3_BUCKET", "langgenie"),
		S3Region:      envOr("S3_REGION", "us-east-1"),
	}
	c.S3SignEndpoint = envOr("S3_SIGN_ENDPOINT", c.S3Endpoint)

	var errs []error
	for name, v := range map[string]string{
		"DATABASE_URL": c.DatabaseURL, "BUS_URL": c.BusURL, "INTERNAL_TOKEN": c.InternalToken,
		"S3_ENDPOINT": c.S3Endpoint, "S3_ACCESS_KEY": c.S3AccessKey, "S3_SECRET_KEY": c.S3SecretKey,
	} {
		if v == "" {
			errs = append(errs, fmt.Errorf("%s is not set", name))
		}
	}
	seconds, err := strconv.Atoi(envOr("WAIT_TIMEOUT_SECONDS", "120"))
	if err != nil || seconds <= 0 {
		errs = append(errs, errors.New("WAIT_TIMEOUT_SECONDS must be a positive whole number"))
	}
	c.WaitTimeout = time.Duration(seconds) * time.Second
	return c, errors.Join(errs...)
}

// envOr treats an empty variable as unset: compose passes `X=` through as "".
func envOr(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}
