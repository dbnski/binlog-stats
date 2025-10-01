package main

import (
    "bytes"
    "compress/gzip"
    "flag"
    "fmt"
    "io"
    "os"
    "sort"
    "strings"

    "github.com/go-mysql-org/go-mysql/replication"
)

type TableStats struct {
    EventCount   int
    TotalSize    int
    LargestEvent int
    LongestEvent int
}

func main() {
    var sortBy string

    flag.StringVar(&sortBy, "sort", "count", "Sort by 'count' or 'size'")
    flag.Parse()

    files := flag.Args()
    if len(files) == 0 {
        fmt.Println("Usage: binlog-stats [-sort count|size] <file> [<file> ...]")
        os.Exit(1)
    }

    tableStats := make(map[string]*TableStats)

    for _, path := range files {
        if err := processBinlog(path, tableStats); err != nil {
            fmt.Fprintf(os.Stderr, "Error processing %s: %v\n", path, err)
        }
    }

    print(tableStats, sortBy)
}

func print(tableStats map[string]*TableStats, sortBy string) {
    type tableEntry struct {
        Name  string
        Stats *TableStats
    }
    var entries []tableEntry
    for name, stats := range tableStats {
        entries = append(entries, tableEntry{name, stats})
    }

    switch strings.ToLower(sortBy) {
    case "size":
        sort.Slice(entries, func(i, j int) bool {
            return entries[i].Stats.TotalSize > entries[j].Stats.TotalSize
        })
    default:
        sort.Slice(entries, func(i, j int) bool {
            return entries[i].Stats.EventCount > entries[j].Stats.EventCount
        })
    }

    maxLen := 16
    for name := range tableStats {
        if len(name) > maxLen {
            maxLen = len(name)
        }
    }

    headerFmt := fmt.Sprintf("%%-%ds %%12s %%12s %%12s %%12s\n", maxLen)
    rowFmt := fmt.Sprintf("%%-%ds %%12d %%12d %%12d %%12d\n", maxLen)

    fmt.Printf(headerFmt, "Table", "Events", "TotalSize", "MaxEvSize", "MaxRowCount")
    for _, entry := range entries {
        s := entry.Stats
        fmt.Printf(rowFmt, entry.Name, s.EventCount, s.TotalSize, s.LargestEvent, s.LongestEvent)
    }
}

func maybeGzipReader(f *os.File) (io.Reader, error) {
    buf := make([]byte, 2)
    if _, err := f.Read(buf); err != nil {
        return nil, err
    }
    f.Seek(0, io.SeekStart)

    if buf[0] == 0x1f && buf[1] == 0x8b {
        gzReader, err := gzip.NewReader(f)
        if err != nil {
            return nil, err
        }
        return gzReader, nil
    }
    return f, nil
}

func processBinlog(path string, tableStats map[string]*TableStats) error {
    f, err := os.Open(path)
    if err != nil {
        return err
    }
    defer f.Close()

    r, err := maybeGzipReader(f)
    if err != nil {
        return err
    }

    b := make([]byte, 4)
    if _, err = r.Read(b); err != nil {
        return err
    } else if !bytes.Equal(b, replication.BinLogFileHeader) {
        return fmt.Errorf("%s is not a valid binlog file, head 4 bytes must fe'bin': %v", path, b)
    }

    parser := replication.NewBinlogParser()
    parser.SetVerifyChecksum(true)

    return parser.ParseReader(r, func(ev *replication.BinlogEvent) error {
        if ev == nil || ev.Event == nil {
            return nil
        }

        switch e := ev.Event.(type) {
        case *replication.RowsEvent:
            table := fmt.Sprintf("%s.%s", string(e.Table.Schema), string(e.Table.Table))
            count := len(e.Rows)
            size := len(ev.RawData)

            stats, ok := tableStats[table]
            if !ok {
                stats = &TableStats{}
                tableStats[table] = stats
            }

            stats.EventCount++
            stats.TotalSize += size
            if size > stats.LargestEvent {
                stats.LargestEvent = size
            }
            if count > stats.LongestEvent {
                stats.LongestEvent = count
            }
        }
        return nil
    })
}