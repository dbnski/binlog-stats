# binlog-stats

**binlog-stats** is a lightweight command-line utility for extracting and displaying statistics from MySQL binary log files.

## Example

```bash
$ ./binlog-stats mysql-bin.000001 mysql-bin.000002
Table                  Events    TotalSize    MaxEvSize  MaxRowCount
test.test                  46        98340         8212          481
```
