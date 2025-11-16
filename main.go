package main

import (
	"crypto/md5"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

const (
	inputDir       = "./input"
	logDirName     = "logs"
	processPrefix  = "r_"
	successPrefix  = "d_"
	failurePrefix  = "f_"
	logTmpName     = "log.tmp"
	logFinalName   = "log.json"
	defaultWorkers = 8
)

type FileLog struct {
	Filename  string `json:"filename"`
	Status    string `json:"status"`
	MD5       string `json:"md5,omitempty"`
	Error     string `json:"error,omitempty"`
	Timestamp string `json:"timestamp"`
}

func main() {
	entries, err := os.ReadDir(inputDir)

	if err != nil {
		fmt.Println("Failed to read input directory:", err)
		return
	}

	for _, e := range entries {
		if !e.IsDir() {
			continue
		}

		name := e.Name()

		// only process folders starting with r_
		if strings.HasPrefix(name, processPrefix) {
			folderPath := filepath.Join(inputDir, name)

			fmt.Println("Processing:", folderPath)

			if err := processFolder(folderPath); err != nil {
				fmt.Println("Error in processing", folderPath, ":", err)
			} else {
				fmt.Println("Completed:", folderPath)
			}
		}
	}
}

func processFolder(folderPath string) error {
	files, err := listFiles(folderPath)

	if err != nil {
		return fmt.Errorf("failed to list files: %w", err)
	}

	sem := make(chan struct{}, defaultWorkers)
	resultsCh := make(chan FileLog, len(files))

	var wg sync.WaitGroup

	for _, name := range files {

		wg.Add(1)
		sem <- struct{}{}

		go func(fileName string) {

			defer wg.Done()
			defer func() { <-sem }()

			filePath := filepath.Join(folderPath, fileName)
			md5Sum, err := computeMD5(filePath)

			filelog := FileLog{
				Filename:  fileName,
				Timestamp: time.Now().UTC().Format(time.RFC3339),
			}
			if err != nil {
				filelog.Status = "error"
				filelog.Error = err.Error()
			} else {
				filelog.Status = "success"
				filelog.MD5 = md5Sum
			}

			resultsCh <- filelog

		}(name)
	}

	go func() {
		wg.Wait()
		close(resultsCh)
	}()

	var results []FileLog
	allSuccess := true

	for filelog := range resultsCh {
		if filelog.Status != "success" {
			allSuccess = false
		}
		results = append(results, filelog)
	}

	if err := writeLogTemp(folderPath, results); err != nil {
		return fmt.Errorf("writeLogTemp failed: %w", err)
	}

	if err := atomicRenameLog(folderPath); err != nil {
		return fmt.Errorf("atomicRenameLog failed: %w", err)
	}

	if err := renameProcessedFolder(folderPath, allSuccess); err != nil {
		return fmt.Errorf("renameFolder failed: %w", err)
	}

	return nil
}

func listFiles(folderPath string) ([]string, error) {

	entries, err := os.ReadDir(folderPath)

	if err != nil {
		return nil, fmt.Errorf("failed to read folder %s: %w", folderPath, err)
	}

	var files []string

	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}

		files = append(files, entry.Name())
	}
	return files, nil
}

func computeMD5(filepath string) (string, error) {
	file, err := os.Open(filepath)

	if err != nil {
		return "", fmt.Errorf("failed to open file %s: %w", filepath, err)
	}

	defer file.Close()

	hasher := md5.New()

	if _, err := io.Copy(hasher, file); err != nil {
		return "", fmt.Errorf("failed to read file %s: %w", filepath, err)
	}

	hashbytes := hasher.Sum(nil)

	return hex.EncodeToString(hashbytes), nil
}

func writeLogTemp(folderPath string, entries []FileLog) error {
	logDir := filepath.Join(folderPath, logDirName)
	tmpPath := filepath.Join(logDir, logTmpName)

	err := func() error {

		if err := os.MkdirAll(logDir, 0755); err != nil {
			return err
		}

		data, err := json.MarshalIndent(entries, "", "  ")
		if err != nil {
			return err
		}

		f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0644)
		if err != nil {
			return err
		}
		defer f.Close()

		if _, err := f.Write(data); err != nil {
			return err
		}

		if err := f.Sync(); err != nil {
			return err
		}

		return nil
	}()

	if err != nil {
		return fmt.Errorf("writeLogTemp failed: %w", err)
	}

	return nil
}

func atomicRenameLog(folderPath string) error {
	logDir := filepath.Join(folderPath, logDirName)
	tmpPath := filepath.Join(logDir, logTmpName)
	finalPath := filepath.Join(logDir, logFinalName)

	if _, err := os.Stat(tmpPath); err != nil {
		return fmt.Errorf("log.tmp not found at %s: %w", tmpPath, err)
	}

	if err := os.Rename(tmpPath, finalPath); err != nil {
		return fmt.Errorf("failed to rename log.tmp -> log.json: %w", err)
	}

	return nil
}

func renameProcessedFolder(folderPath string, allSuccess bool) error {
	parent := filepath.Dir(folderPath)
	base := filepath.Base(folderPath)

	if !strings.HasPrefix(base, processPrefix) {
		return fmt.Errorf("unexpected folder name format: %s", base)
	}

	id := strings.TrimPrefix(base, processPrefix)
	if id == "" {
		return fmt.Errorf("missing id in folder name: %s", base)
	}

	// Determine target prefix
	var targetName string
	if allSuccess {
		targetName = successPrefix + id
	} else {
		targetName = failurePrefix + id
	}

	targetPath := filepath.Join(parent, targetName)

	// Avoid overwriting an existing destination
	if _, err := os.Stat(targetPath); err == nil {
		// Already exists — add timestamp
		targetName = fmt.Sprintf("%s_%d", targetName, time.Now().Unix())
		targetPath = filepath.Join(parent, targetName)
	}

	// Atomic rename
	if err := os.Rename(folderPath, targetPath); err != nil {
		return fmt.Errorf("failed to rename %s -> %s: %w", folderPath, targetPath, err)
	}

	return nil
}
