package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/asticode/go-astits"
	"github.com/gin-gonic/gin"
)

type Segment struct {
	Offset   int64
	Length   int64
	StartPTS float64
	EndPTS   float64
}

type VideoIndex struct {
	Segments  []Segment
	FileSize  int64
	FilePath  string
	CreatedAt int64
}

type countingReader struct {
	r      io.Reader
	offset int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	atomic.AddInt64(&c.offset, int64(n))
	return n, err
}

func (c *countingReader) Offset() int64 {
	return atomic.LoadInt64(&c.offset)
}

var (
	segmentDuration  float64
	cacheExpireHours int
	mountDir         string
	indexCache       = make(map[string]*VideoIndex)
	cacheMutex       sync.RWMutex
)

func main() {
	flag.Float64Var(&segmentDuration, "duration", 10.0, "Segment duration in seconds")
	flag.IntVar(&cacheExpireHours, "cache-expire", 168, "Cache expire time in hours (default 7 days)")
	flag.StringVar(&mountDir, "mount-dir", "", "Mount directory for HLS files")

	flag.Parse()

	fmt.Printf("Segment duration: %.1f seconds\n", segmentDuration)
	fmt.Printf("Cache expire: %d hours\n", cacheExpireHours)

	go startCacheCleanup()

	r := gin.Default()
	r.GET("/*path", handleRequest)

	fmt.Println("Server running at http://localhost:8080")
	r.Run(":8080")
}

func handleRequest(c *gin.Context) {
	reqPath := c.Param("path")
	reqPath = strings.TrimPrefix(reqPath, "/")
	reqPath = filepath.Join(mountDir, reqPath)

	if strings.HasSuffix(reqPath, ".m3u8") {
		handleM3U8(c, reqPath)
	} else if strings.HasSuffix(reqPath, ".ts") {
		handleTS(c, reqPath)
	} else {
		c.Status(http.StatusNotFound)
	}
}

func startCacheCleanup() {
	ticker := time.NewTicker(time.Hour)
	defer ticker.Stop()

	for range ticker.C {
		cleanExpiredCache()
	}
}

func cleanExpiredCache() {
	cacheMutex.Lock()
	defer cacheMutex.Unlock()

	now := time.Now().Unix()
	expireSeconds := int64(cacheExpireHours) * 3600

	for path, idx := range indexCache {
		if now-idx.CreatedAt > expireSeconds {
			delete(indexCache, path)
			fmt.Printf("Cache expired: %s\n", path)
		}
	}
}

func getOrCreateIndex(tsPath string) (*VideoIndex, error) {
	cacheMutex.RLock()
	if idx, ok := indexCache[tsPath]; ok {
		cacheMutex.RUnlock()
		return idx, nil
	}
	cacheMutex.RUnlock()

	cacheMutex.Lock()
	defer cacheMutex.Unlock()

	if idx, ok := indexCache[tsPath]; ok {
		return idx, nil
	}

	fmt.Printf("Building index for: %s\n", tsPath)
	idx, err := buildIndex(tsPath)
	if err != nil {
		return nil, err
	}

	indexCache[tsPath] = idx
	fmt.Printf("Cached: %s\n", tsPath)
	return idx, nil
}

func buildIndex(tsPath string) (*VideoIndex, error) {
	file, err := os.Open(tsPath)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	stat, _ := file.Stat()
	fileSize := stat.Size()

	cr := &countingReader{r: file}
	dmx := astits.NewDemuxer(context.Background(), cr)

	var videoPID uint16
	var segmentStart int64 = -1
	var segmentStartPTS float64
	var lastPTS float64
	var gotFirstIDR bool
	var segments []Segment
	var lastProgress int

	for {
		data, err := dmx.NextData()
		if err != nil {
			if errors.Is(err, astits.ErrNoMorePackets) ||
				errors.Is(err, io.EOF) {
				break
			}
			return nil, err
		}

		if data.PMT != nil {
			for _, es := range data.PMT.ElementaryStreams {
				if es.StreamType == astits.StreamTypeH264Video {
					videoPID = es.ElementaryPID
				}
			}
		}

		if videoPID == 0 || data.PID != videoPID {
			continue
		}

		if data.PES == nil || data.PES.Header == nil ||
			data.PES.Header.OptionalHeader == nil {
			continue
		}

		pts := float64(data.PES.Header.OptionalHeader.PTS.Base) / 90000.0

		if isIDR(data.PES.Data) {
			if !gotFirstIDR {
				segmentStart = cr.Offset()
				segmentStartPTS = pts
				lastPTS = pts
				gotFirstIDR = true
				continue
			}

			elapsed := pts - segmentStartPTS
			if elapsed >= segmentDuration {
				segments = append(segments, Segment{
					Offset:   segmentStart,
					Length:   cr.Offset() - segmentStart,
					StartPTS: segmentStartPTS,
					EndPTS:   pts,
				})

				segmentStart = cr.Offset()
				segmentStartPTS = pts
			}

			lastPTS = pts
		}

		if gotFirstIDR {
			progress := int(float64(cr.Offset()) / float64(fileSize) * 100)
			if progress > lastProgress && progress%10 == 0 {
				fmt.Printf("Indexing %s: %d%%\n", tsPath, progress)
				lastProgress = progress
			}
		}
	}

	if gotFirstIDR && segmentStart < fileSize {
		segments = append(segments, Segment{
			Offset:   segmentStart,
			Length:   fileSize - segmentStart,
			StartPTS: segmentStartPTS,
			EndPTS:   lastPTS,
		})
	}

	fmt.Printf("Indexed %s: %d segments\n", tsPath, len(segments))

	return &VideoIndex{
		Segments:  segments,
		FileSize:  fileSize,
		FilePath:  tsPath,
		CreatedAt: time.Now().Unix(),
	}, nil
}

func handleM3U8(c *gin.Context, m3u8Path string) {
	tsPath := strings.TrimSuffix(m3u8Path, ".m3u8") + ".ts"

	idx, err := getOrCreateIndex(tsPath)
	if err != nil {
		c.String(http.StatusNotFound, "file not found: %s", tsPath)
		return
	}

	if len(idx.Segments) == 0 {
		c.String(http.StatusInternalServerError, "no segments")
		return
	}

	c.Header("Content-Type", "application/vnd.apple.mpegurl")

	var maxDuration float64
	for _, s := range idx.Segments {
		d := s.EndPTS - s.StartPTS
		if d > maxDuration {
			maxDuration = d
		}
	}

	targetDuration := int(math.Ceil(maxDuration))
	if targetDuration <= 0 {
		targetDuration = 1
	}

	fmt.Fprintln(c.Writer, "#EXTM3U")
	fmt.Fprintln(c.Writer, "#EXT-X-VERSION:4")
	fmt.Fprintf(c.Writer, "#EXT-X-TARGETDURATION:%d\n", targetDuration)
	fmt.Fprintln(c.Writer, "#EXT-X-PLAYLIST-TYPE:VOD")
	fmt.Fprintln(c.Writer, "#EXT-X-MEDIA-SEQUENCE:0")

	tsFilename := strings.Replace(tsPath, mountDir, "", 1)
	for _, s := range idx.Segments {
		duration := s.EndPTS - s.StartPTS
		if duration <= 0 {
			duration = float64(targetDuration)
		}

		fmt.Fprintf(c.Writer, "#EXTINF:%.3f,\n", duration)
		fmt.Fprintf(c.Writer, "#EXT-X-BYTERANGE:%d@%d\n", s.Length, s.Offset)
		fmt.Fprintln(c.Writer, tsFilename)
	}

	fmt.Fprintln(c.Writer, "#EXT-X-ENDLIST")
}

func handleTS(c *gin.Context, tsPath string) {
	idx, err := getOrCreateIndex(tsPath)
	if err != nil {
		c.String(http.StatusNotFound, "file not found: %s", tsPath)
		return
	}

	file, err := os.Open(tsPath)
	if err != nil {
		c.Status(http.StatusInternalServerError)
		return
	}
	defer file.Close()

	rangeHeader := c.GetHeader("Range")
	if rangeHeader == "" {
		http.ServeFile(c.Writer, c.Request, tsPath)
		return
	}

	rangeHeader = strings.TrimPrefix(rangeHeader, "bytes=")
	parts := strings.Split(rangeHeader, "-")

	start, _ := strconv.ParseInt(parts[0], 10, 64)
	var end int64

	if len(parts) > 1 && parts[1] != "" {
		end, _ = strconv.ParseInt(parts[1], 10, 64)
	} else {
		end = idx.FileSize - 1
	}

	if end >= idx.FileSize {
		end = idx.FileSize - 1
	}

	length := end - start + 1

	c.Header("Content-Type", "video/mp2t")
	c.Header("Content-Range",
		fmt.Sprintf("bytes %d-%d/%d", start, end, idx.FileSize))
	c.Header("Content-Length", strconv.FormatInt(length, 10))
	c.Status(http.StatusPartialContent)

	file.Seek(start, 0)
	io.CopyN(c.Writer, file, length)
}

func isIDR(data []byte) bool {
	for i := 0; i < len(data); {
		var offset int

		if i+3 < len(data) && data[i] == 0x00 && data[i+1] == 0x00 && data[i+2] == 0x01 {
			offset = 3
		} else if i+4 < len(data) && data[i] == 0x00 && data[i+1] == 0x00 && data[i+2] == 0x00 && data[i+3] == 0x01 {
			offset = 4
		} else {
			i++
			continue
		}

		if i+offset >= len(data) {
			break
		}

		naluType := data[i+offset] & 0x1F
		if naluType == 5 {
			return true
		}

		if naluType == 1 || naluType == 5 || naluType == 6 || naluType == 7 || naluType == 8 {
			i += offset
		} else {
			i++
		}
	}
	return false
}
