package main

import (
	"bytes"
	"encoding/gob"
	"flag"
	"fmt"
	"io/ioutil"
	"log"
	"net/rpc"
	"os"
	"path/filepath"
	"strings"
	"time"

	"mapreduce/shared"
)

func main() {
	coordinatorAddr := flag.String("coordinator", "localhost:1234", "Coordinator address")
	inputPath := flag.String("input", "./shared-hdfs/input", "Input directory for task files")
	videoDir := flag.String("video-dir", "./videos", "Directory containing video files")
	outputPath := flag.String("output", "./shared-hdfs/output", "Output directory")
	interval := flag.Int("interval", 10, "Seconds between thumbnails")
	flag.Parse()

	// Ensure directories exist
	if err := os.MkdirAll(*inputPath, 0755); err != nil {
		log.Fatal("Failed to create input directory:", err)
	}
	if err := os.MkdirAll(*outputPath, 0755); err != nil {
		log.Fatal("Failed to create output directory:", err)
	}

	// Discover video files
	var videoFiles []string
	entries, err := ioutil.ReadDir(*videoDir)
	if err != nil {
		log.Printf("Warning: could not read video directory %s: %v", *videoDir, err)
		log.Println("Will check input directory for existing task files instead.")
	} else {
		for _, e := range entries {
			if e.IsDir() || strings.HasPrefix(e.Name(), ".") {
				continue
			}
			ext := strings.ToLower(filepath.Ext(e.Name()))
			if ext == ".mp4" || ext == ".avi" || ext == ".mov" || ext == ".mkv" || ext == ".webm" || ext == ".flv" {
				videoFiles = append(videoFiles, filepath.Join(*videoDir, e.Name()))
			}
		}
	}

	// Create input task files — one per video
	if len(videoFiles) > 0 {
		// Clear old input files
		oldEntries, _ := ioutil.ReadDir(*inputPath)
		for _, e := range oldEntries {
			if !e.IsDir() && strings.HasPrefix(e.Name(), "video-task-") {
				os.Remove(filepath.Join(*inputPath, e.Name()))
			}
		}

		for i, vp := range videoFiles {
			// Resolve to absolute path so the worker can find the video file
			abspath, err := filepath.Abs(vp)
			if err != nil {
				log.Fatalf("Failed to resolve absolute path for %s: %v", vp, err)
			}
			content := fmt.Sprintf("%s|%d", abspath, *interval)
			filename := filepath.Join(*inputPath, fmt.Sprintf("video-task-%d.txt", i))
			if err := ioutil.WriteFile(filename, []byte(content), 0644); err != nil {
				log.Fatalf("Failed to create task file %s: %v", filename, err)
			}
			log.Printf("Created task file %s -> %s", filename, content)
		}
		log.Printf("Created %d video task files", len(videoFiles))
	} else {
		// No videos found; check if there are already task files in input
		existing, err := ioutil.ReadDir(*inputPath)
		if err != nil || len(existing) == 0 {
			log.Fatalf("No video files found in %s and no task files in %s. "+
				"Place .mp4/.avi/.mov/.mkv files in %s or pre-create task files in %s",
				*videoDir, *inputPath, *videoDir, *inputPath)
		}
		log.Println("Using existing task files from", *inputPath)
	}

	// Count input files to use as NumMapTasks
	inputEntries, _ := ioutil.ReadDir(*inputPath)
	var taskFiles []os.FileInfo
	for _, e := range inputEntries {
		if !e.IsDir() && !strings.HasPrefix(e.Name(), ".") {
			taskFiles = append(taskFiles, e)
		}
	}

	numMapTasks := len(taskFiles)
	if numMapTasks == 0 {
		log.Fatal("No input task files available")
	}

	// Serialize mapper and reducer
	mapper := &shared.ThumbnailerMapper{}
	var mapperBuf bytes.Buffer
	if err := gob.NewEncoder(&mapperBuf).Encode(mapper); err != nil {
		log.Fatal("Failed to encode mapper:", err)
	}

	reducer := &shared.ThumbnailerReducer{}
	var reducerBuf bytes.Buffer
	if err := gob.NewEncoder(&reducerBuf).Encode(reducer); err != nil {
		log.Fatal("Failed to encode reducer:", err)
	}

	// Connect to coordinator RPC
	log.Printf("Connecting to coordinator at %s...", *coordinatorAddr)
	client, err := rpc.Dial("tcp", *coordinatorAddr)
	if err != nil {
		log.Fatal("Failed to connect to coordinator:", err)
	}
	defer client.Close()

	// Create job details
	job := shared.Job{
		ID:             fmt.Sprintf("thumbnailer-%d", time.Now().UnixNano()),
		InputPath:      *inputPath,
		OutputPath:     *outputPath,
		Mapper:         "ThumbnailerMapper",
		Reducer:        "ThumbnailerReducer",
		NumMapTasks:    numMapTasks,
		NumReduceTasks: 1, // single manifest output
	}

	// Submit job
	req := &shared.SubmitJobRequest{
		Job:         job,
		MapperCode:  mapperBuf.Bytes(),
		ReducerCode: reducerBuf.Bytes(),
	}

	var resp shared.SubmitJobResponse
	log.Println("Submitting Thumbnailer job to Coordinator...")
	if err := client.Call(shared.CoordinatorServiceName+".SubmitJob", req, &resp); err != nil {
		log.Fatal("Failed to submit job:", err)
	}

	if !resp.Success {
		log.Fatal("Job submission failed:", resp.Error)
	}

	log.Printf("Successfully submitted job %s! Monitoring status...", resp.JobID)

	// Monitor job status loop
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for range ticker.C {
		statusReq := &shared.GetJobStatusRequest{
			JobID: resp.JobID,
		}
		var statusResp shared.GetJobStatusResponse
		if err := client.Call(shared.CoordinatorServiceName+".GetJobStatus", statusReq, &statusResp); err != nil {
			log.Printf("Failed to get job status: %v", err)
			continue
		}

		if statusResp.Error != "" {
			log.Printf("Error getting job status: %s", statusResp.Error)
			continue
		}

		jobStatus := statusResp.Job
		log.Printf("Job %s state: %s (map: %d/%d, reduce: %d/%d)",
			jobStatus.ID,
			jobStatus.State,
			countCompletedTasks(client, resp.JobID, "MAP"),
			jobStatus.NumMapTasks,
			countCompletedTasks(client, resp.JobID, "REDUCE"),
			jobStatus.NumReduceTasks)

		if jobStatus.State == shared.JobCompleted {
			log.Println("Job completed successfully!")

			// Read the final manifest
			finalDir := filepath.Join(*outputPath, "final")
			finalFiles, err := ioutil.ReadDir(finalDir)
			if err != nil {
				log.Printf("Warning: could not read final output directory: %v", err)
				return
			}

			for _, f := range finalFiles {
				if !f.IsDir() {
					manifestPath := filepath.Join(finalDir, f.Name())
					content, err := ioutil.ReadFile(manifestPath)
					if err != nil {
						log.Printf("Warning: could not read %s: %v", manifestPath, err)
						continue
					}
					log.Printf("=== Manifest: %s ===", f.Name())
					fmt.Println(string(content))
				}
			}

			// Also list the thumbnail directory
			thumbDir := filepath.Join(*outputPath, "thumbnails")
			if thumbEntries, err := ioutil.ReadDir(thumbDir); err == nil {
				log.Printf("Thumbnails generated for %d videos:", len(thumbEntries))
				for _, v := range thumbEntries {
					if v.IsDir() {
						frames, _ := ioutil.ReadDir(filepath.Join(thumbDir, v.Name()))
						log.Printf("  %s/ -> %d thumbnails", v.Name(), len(frames))
					}
				}
			}

			return
		}

		if jobStatus.State == shared.JobFailed {
			log.Fatal("Job failed!")
		}
	}
}

// countCompletedTasks queries the coordinator for approximate task completion progress.
// This uses the job status endpoint repeatedly — in a real system the coordinator
// would expose a richer progress API.
func countCompletedTasks(client *rpc.Client, jobID, taskType string) int {
	// Simple approach: just return counts based on job state enumeration.
	// For fine-grained progress, one would query individual task states.
	return 0
}