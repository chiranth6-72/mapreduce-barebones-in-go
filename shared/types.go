package shared

import (
	"bytes"
	"encoding/gob"
	"fmt"
	"io/ioutil"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

// Job represents a complete MapReduce job
type Job struct {
	ID             string    `json:"id"`
	InputPath      string    `json:"input_path"`
	OutputPath     string    `json:"output_path"`
	Mapper         string    `json:"mapper"`  // Name of mapper implementation
	Reducer        string    `json:"reducer"` // Name of reducer implementation
	NumMapTasks    int       `json:"num_map_tasks"`
	NumReduceTasks int       `json:"num_reduce_tasks"`
	State          JobState  `json:"state"`
	CreatedAt      time.Time `json:"created_at"`
	CompletedAt    *time.Time `json:"completed_at,omitempty"`
}

// JobState represents the current state of a job
type JobState int

const (
	JobPending JobState = iota
	JobMapping
	JobShuffling
	JobReducing
	JobCompleted
	JobFailed
)

func (s JobState) String() string {
	switch s {
	case JobPending:
		return "PENDING"
	case JobMapping:
		return "MAPPING"
	case JobShuffling:
		return "SHUFFLING"
	case JobReducing:
		return "REDUCING"
	case JobCompleted:
		return "COMPLETED"
	case JobFailed:
		return "FAILED"
	default:
		return "UNKNOWN"
	}
}

func (s JobState) MarshalJSON() ([]byte, error) {
	return []byte(fmt.Sprintf("%q", s.String())), nil
}

// TaskType represents the type of task
type TaskType int

const (
	TaskMap TaskType = iota
	TaskReduce
)

func (t TaskType) String() string {
	switch t {
	case TaskMap:
		return "MAP"
	case TaskReduce:
		return "REDUCE"
	default:
		return "UNKNOWN"
	}
}

func (t TaskType) MarshalJSON() ([]byte, error) {
	return []byte(fmt.Sprintf("%q", t.String())), nil
}

// Task represents a single unit of work
type Task struct {
	ID          string     `json:"id"`
	JobID       string     `json:"job_id"`
	TaskType    TaskType   `json:"task_type"`
	TaskIndex   int        `json:"task_index"` // 0-based index for this task type
	State       TaskState  `json:"state"`
	WorkerID    string     `json:"worker_id"`
	AssignedAt  time.Time  `json:"assigned_at"`
	StartedAt   *time.Time `json:"started_at,omitempty"`
	CompletedAt *time.Time `json:"completed_at,omitempty"`
	Error       string     `json:"error,omitempty"`
}

// TaskState represents the current state of a task
type TaskState int

const (
	TaskPending TaskState = iota
	TaskAssigned
	TaskRunning
	TaskCompleted
	TaskFailed
)

func (s TaskState) String() string {
	switch s {
	case TaskPending:
		return "PENDING"
	case TaskAssigned:
		return "ASSIGNED"
	case TaskRunning:
		return "RUNNING"
	case TaskCompleted:
		return "COMPLETED"
	case TaskFailed:
		return "FAILED"
	default:
		return "UNKNOWN"
	}
}

func (s TaskState) MarshalJSON() ([]byte, error) {
	return []byte(fmt.Sprintf("%q", s.String())), nil
}

// KeyValue represents an intermediate key-value pair
type KeyValue struct {
	Key   string
	Value string
}

// WorkerInfo represents a registered worker
type WorkerInfo struct {
	ID           string    `json:"id"`
	Address      string    `json:"address"`
	LastSeen     time.Time `json:"last_seen"`
	Active       bool      `json:"active"`
	TasksHandled int       `json:"tasks_handled"`
}

// Mapper is the interface that user-defined mappers must implement
type Mapper interface {
	Map(key string, value string, output chan<- KeyValue)
}

// MapperWithSetup is an optional extension that lets a mapper
// receive runtime configuration (like the output path) before Map is called.
type MapperWithSetup interface {
	Mapper
	Setup(outputPath string)
}

// Reducer is the interface that user-defined reducers must implement
type Reducer interface {
	Reduce(key string, values <-chan string, output chan<- string)
}

// ReducerWithSetup is an optional extension that lets a reducer
// receive runtime configuration before Reduce is called.
type ReducerWithSetup interface {
	Reducer
	Setup(outputPath string)
}

// WordCountMapper implements Mapper for word count
type WordCountMapper struct{}

func (m *WordCountMapper) Map(key string, value string, output chan<- KeyValue) {
	// Split value into words
	words := strings.Fields(value)
	for _, word := range words {
		// Clean word: remove punctuation, convert to lowercase
		cleanWord := strings.ToLower(strings.Trim(word, ".,!?;:\"'()[]{}&*@#$%/\\<>"))
		if cleanWord != "" {
			output <- KeyValue{Key: cleanWord, Value: "1"}
		}
	}
}

// WordCountReducer implements Reducer for word count
type WordCountReducer struct{}

func (r *WordCountReducer) Reduce(key string, values <-chan string, output chan<- string) {
	count := 0
	for range values {
		count++
	}
	output <- fmt.Sprintf("%d", count)
}

// InvertedIndexMapper implements Mapper for inverted index
type InvertedIndexMapper struct{}

func (m *InvertedIndexMapper) Map(key string, value string, output chan<- KeyValue) {
	// key is document ID, value is document content
	words := strings.Fields(value)
	for _, word := range words {
		cleanWord := strings.ToLower(strings.Trim(word, ".,!?;:\"'()[]{}&*@#$%/\\<>"))
		if cleanWord != "" {
			output <- KeyValue{Key: cleanWord, Value: key}
		}
	}
}

// InvertedIndexReducer implements Reducer for inverted index
type InvertedIndexReducer struct{}

func (r *InvertedIndexReducer) Reduce(key string, values <-chan string, output chan<- string) {
	// Collect all document IDs for this word, deduplicate them
	docsMap := make(map[string]bool)
	for docID := range values {
		docsMap[docID] = true
	}

	var docs []string
	for docID := range docsMap {
		docs = append(docs, docID)
	}
	// Output as comma-separated list
	output <- strings.Join(docs, ",")
}

// --------------------------------------------------------------------------
// Thumbnailer — extract thumbnail frames from video files using ffmpeg
// --------------------------------------------------------------------------

// ThumbnailerMapper reads video file paths and thumbnail intervals from input,
// shells out to ffmpeg to extract frames, and emits metadata for the reducer.
type ThumbnailerMapper struct {
	OutputPath string // set by Setup() on the worker side
}

func (m *ThumbnailerMapper) Setup(outputPath string) {
	m.OutputPath = outputPath
}

func (m *ThumbnailerMapper) Map(key string, value string, output chan<- KeyValue) {
	// Parse: "video_path|interval_seconds"
	parts := strings.SplitN(value, "|", 2)
	if len(parts) != 2 {
		log.Printf("ThumbnailerMapper: invalid input for key %q (expected 'path|interval')", key)
		return
	}
	videoPath := parts[0]
	interval := parts[1]

	videoName := strings.TrimSuffix(filepath.Base(videoPath), filepath.Ext(videoPath))
	thumbnailDir := filepath.Join(m.OutputPath, "thumbnails", videoName)
	if err := os.MkdirAll(thumbnailDir, 0755); err != nil {
		log.Printf("ThumbnailerMapper: failed to create dir %s: %v", thumbnailDir, err)
		return
	}

	// Find ffmpeg: try PATH first, then look beside the executable
	ffmpegPath := "ffmpeg"
	if _, err := exec.LookPath(ffmpegPath); err != nil {
		// Fallback: look in the same directory as the worker executable
		if exe, exeErr := os.Executable(); exeErr == nil {
			candidate := filepath.Join(filepath.Dir(exe), "ffmpeg.exe")
			if _, statErr := os.Stat(candidate); statErr == nil {
				ffmpegPath = candidate
			}
		}
	}

	// Run ffmpeg to extract one frame every <interval> seconds
	pattern := filepath.Join(thumbnailDir, "frame_%04d.jpg")
	// quality 2 = very high quality JPEG (2-31 scale, lower is better)
	args := []string{"-i", videoPath, "-vf", fmt.Sprintf("fps=1/%s", interval), "-q:v", "2", "-y", pattern}
	cmd := exec.Command(ffmpegPath, args...)

	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	log.Printf("ThumbnailerMapper: running %s on %s (interval=%ss, pattern=%s)", ffmpegPath, videoPath, interval, pattern)
	if err := cmd.Run(); err != nil {
		log.Printf("ThumbnailerMapper: ffmpeg failed for %s: %v\n%s", videoPath, err, stderr.String())
		return
	}

	// Collect generated thumbnails
	entries, err := ioutil.ReadDir(thumbnailDir)
	if err != nil {
		log.Printf("ThumbnailerMapper: failed to read %s: %v", thumbnailDir, err)
		return
	}

	var thumbnails []string
	for _, e := range entries {
		if !e.IsDir() && strings.HasPrefix(e.Name(), "frame_") {
			thumbnails = append(thumbnails, e.Name())
		}
	}

	// Emit: key = video name, value = comma-separated list of thumbnail filenames
	output <- KeyValue{Key: videoName, Value: strings.Join(thumbnails, ",")}
}

// ThumbnailerReducer collects all thumbnail lists per video and writes a JSON manifest.
type ThumbnailerReducer struct {
	OutputPath string // set by Setup() on the worker side
}

func (r *ThumbnailerReducer) Setup(outputPath string) {
	r.OutputPath = outputPath
}

func (r *ThumbnailerReducer) Reduce(key string, values <-chan string, output chan<- string) {
	// Values are comma-separated thumbnail filenames; collect them
	var allThumbnails []string
	seen := make(map[string]bool)
	for v := range values {
		for _, t := range strings.Split(v, ",") {
			t = strings.TrimSpace(t)
			if t != "" && !seen[t] {
				seen[t] = true
				allThumbnails = append(allThumbnails, t)
			}
		}
	}

	// Output a JSON fragment: later concatenated into a full manifest by the coordinator
	manifestEntry := fmt.Sprintf(`{"video":"%s","thumbnails":["%s"],"count":%d}`,
		key, strings.Join(allThumbnails, `","`), len(allThumbnails))
	output <- manifestEntry
}

func init() {
	gob.Register(&WordCountMapper{})
	gob.Register(&WordCountReducer{})
	gob.Register(&InvertedIndexMapper{})
	gob.Register(&InvertedIndexReducer{})
	gob.Register(&ThumbnailerMapper{})
	gob.Register(&ThumbnailerReducer{})
}