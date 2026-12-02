# Thumbnail Grid Generator — Real-World MapReduce Use Case

A distributed video thumbnail extractor built on the MapReduce framework.  
Takes a library of video files, extracts thumbnail frames in parallel across workers, and produces a JSON manifest.

## Problem

Generating thumbnails for a large video library is computationally expensive and time-consuming.  
A single 2-hour video at one frame per 10 seconds requires 720 ffmpeg transcoding calls — sequentially that takes minutes.  
With MapReduce, the work is split across N workers, cutting the wall-clock time nearly N-fold.

## Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                        Coordinator                              │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────────────┐  │
│  │ Task Scheduler│  │ State Tracker│  │ Fault Monitor        │  │
│  └──────┬───────┘  └──────┬───────┘  └──────────┬───────────┘  │
└─────────┼──────────────────┼─────────────────────┼──────────────┘
          │                  │                     │
    ┌─────▼──────┐    ┌─────▼──────┐       ┌──────▼──────┐
    │  Worker 1  │    │  Worker 2  │  ...  │  Worker N   │
    │ ┌─────────┐│    │ ┌─────────┐│       │ ┌─────────┐ │
    │ │ ffmpeg  ││    │ │ ffmpeg  ││       │ │ ffmpeg  │ │
    │ └─────────┘│    │ └─────────┘│       │ └─────────┘ │
    └─────┬──────┘    └─────┬──────┘       └──────┬──────┘
          │                  │                     │
          └──────────────────┼─────────────────────┘
                             │
                    ┌────────▼────────┐
                    │  Shared Storage │
                    │  (filesystem)   │
                    │                 │
                    │  /input/        │
                    │   video-task-0.txt  "v1.mp4|10"        │
                    │   video-task-1.txt  "v2.mp4|10"        │
                    │  /output/       │
                    │   thumbnails/   │
                    │    v1/frame_0001.jpg  ...               │
                    │    v2/frame_0001.jpg  ...               │
                    │   final/part-0  (JSON manifest)        │
                    └─────────────────┘
```

## Data Flow

### 1. Client creates task files

The client scans a video directory and writes one text file per video into the input directory:

**`shared-hdfs/input/video-task-0.txt`**
```
/absolute/path/to/video.mp4|10
```

The format is `video_absolute_path|interval_seconds`.  
This small text file is what the MapReduce framework reads — not the video itself.

### 2. Map phase (thumbnail extraction)

Each worker receives a map task containing one task file. The **ThumbnailerMapper**:

1. Parses the file content → extracts `videoPath` and `interval`
2. Determines the video name from the filename (e.g., `video` from `video.mp4`)
3. Creates `{outputPath}/thumbnails/{videoName}/`
4. Shells out to **ffmpeg**:  
   `ffmpeg -i <videoPath> -vf fps=1/<interval> -q:v 2 <pattern>`
5. Lists the generated `.jpg` files in the thumbnail directory
6. Emits a key-value pair:  
   **Key:** `videoName` — **Value:** `frame_0001.jpg,frame_0002.jpg,...`

### 3. Reduce phase (manifest generation)

The **ThumbnailerReducer** collects all thumbnail lists per video and outputs a JSON fragment:

```
test-video-1	{"video":"test-video-1","thumbnails":["frame_0001.jpg",...],"count":6}
```

### 4. Output

```
shared-hdfs/output/
├── thumbnails/
│   ├── test-video-1/
│   │   ├── frame_0001.jpg
│   │   ├── frame_0002.jpg
│   │   └── ...
│   └── test-video-2/
│       ├── frame_0001.jpg
│       └── ...
└── final/
    └── part-0          ← JSON manifest
```

## Requirements

- **ffmpeg** must be installed and available in `PATH` (or beside the worker executable)
- Video files must be accessible from the worker processes (use absolute paths)

### Installing ffmpeg

**Windows:**
```powershell
# Download from gyan.dev and extract, or use:
winget install ffmpeg
```

**Linux / macOS:**
```bash
# macOS
brew install ffmpeg

# Ubuntu/Debian
sudo apt install ffmpeg

# Fedora
sudo dnf install ffmpeg
```

## Usage

### 1. Start the cluster

```bash
# Terminal 1: Coordinator
bin/coordinator.exe 1234 8081 ./shared-hdfs

# Terminal 2: Worker (start as many as needed)
bin/worker.exe worker1 localhost:1234 ./shared-hdfs
bin/worker.exe worker2 localhost:1234 ./shared-hdfs
```

### 2. Run the thumbnailer

```bash
bin/thumbnailer.exe \
  --coordinator localhost:1234 \
  --video-dir ./videos \          # directory containing .mp4/.avi/.mov/.mkv files
  --interval 10 \                  # one frame every N seconds
  --input ./shared-hdfs/input \    # where task files are written
  --output ./shared-hdfs/output    # where thumbnails + manifest go
```

### 3. View results

```bash
# Thumbnail manifest
cat shared-hdfs/output/final/part-0

# List generated thumbnails
ls shared-hdfs/output/thumbnails/*/
```

## Example Output

**Manifest (`part-0`):**
```
my-video	{"video":"my-video","thumbnails":["frame_0001.jpg","frame_0002.jpg","frame_0003.jpg","frame_0004.jpg","frame_0005.jpg","frame_0006.jpg"],"count":6}
```

**Thumbnails (320×240 JPEG):**
```
shared-hdfs/output/thumbnails/my-video/
├── frame_0001.jpg   (12.8 KB)
├── frame_0002.jpg   (12.6 KB)
├── frame_0003.jpg   (13.3 KB)
├── frame_0004.jpg   (12.5 KB)
├── frame_0005.jpg   (12.7 KB)
└── frame_0006.jpg   (12.7 KB)
```

## Customization

### Change thumbnail quality

Edit the `-q:v` parameter in `shared/types.go` (lower = better quality, 2–31 scale):

```go
args := []string{"-i", videoPath, "-vf", fmt.Sprintf("fps=1/%s", interval), "-q:v", "2", "-y", pattern}
```

### Change thumbnail resolution

Add a `-s` flag to the ffmpeg args, or modify the `-vf` filter:

```go
// Extract at 640x480 instead of source resolution
args := []string{"-i", videoPath, "-s", "640x480", "-vf", ..., "-y", pattern}
```

### Output custom metadata

Modify `ThumbnailerReducer.Reduce` to include video duration, codec, or resolution in the manifest JSON.

## Framework Extension: MapperWithSetup / ReducerWithSetup

This use case introduced two optional interfaces that mappers and reducers can implement to receive runtime configuration:

```go
type MapperWithSetup interface {
    Mapper
    Setup(outputPath string)
}

type ReducerWithSetup interface {
    Reducer
    Setup(outputPath string)
}
```

When the worker detects a mapper/reducer implements these, it calls `Setup(outputPath)` before executing.  
Existing mappers (WordCount, InvertedIndex) are unaffected as they don't implement the interface.

## Scaling

| Workers | Videos | Interval | Wall-clock speedup |
|---------|--------|----------|--------------------|
| 1       | 10     | 10s      | Baseline           |
| 2       | 10     | 10s      | ~2×                |
| 4       | 10     | 10s      | ~4×                |
| N       | M      | any      | ~min(N, M)×        |

The speedup is linear in the number of workers because each video is processed independently — the perfect MapReduce workload.