package mr

import (
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode"
)

//go test ./mr/ -v -run TestWordCount

// 从 wc.go 抄过来的 Map/Reduce，用于测试
func wcMap(filename string, contents string) []KeyValue {
	ff := func(r rune) bool { return !unicode.IsLetter(r) }
	words := strings.FieldsFunc(contents, ff)
	kva := []KeyValue{}
	for _, w := range words {
		kva = append(kva, KeyValue{w, "1"})
	}
	return kva
}

func wcReduce(key string, values []string) string {
	return strconv.Itoa(len(values))
}

func TestWordCount(t *testing.T) {
	os.Setenv("MR_TCP", "1") // Windows 上用 TCP

	// 创建临时目录，放几个小测试文件
	tmpDir, err := os.MkdirTemp("", "mr-test-*")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(tmpDir)

	files := []string{
		tmpDir + "/pg-1.txt",
		tmpDir + "/pg-2.txt",
		tmpDir + "/pg-3.txt",
		tmpDir + "/pg-4.txt",
		tmpDir + "/pg-5.txt",
	}
	contents := []string{
		"hello world hello go go go go go",
		"hello world map reduce map reduce map",
		"go go go map reduce world",
		"map reduce map reduce map reduce map reduce",
		"hello world go map reduce map reduce map",
	}
	for i, f := range files {
		os.WriteFile(f, []byte(contents[i]), 0644)
	}

	// 生成正确输出（顺序版）
	correct := computeCorrect(files)

	// 启动 coordinator，2 个 worker（文件数 > worker 数）
	coord := MakeCoordinator(files, 5)
	time.Sleep(200 * time.Millisecond)

	// 启动 2 个 worker goroutine
	done := make(chan bool, 3)
	for i := 0; i < 3; i++ {
		go func(id int) {
			Worker(wcMap, wcReduce)
			done <- true
		}(i)
	}

	// 等 coordinator 完成
	for !coord.Done() {
		time.Sleep(500 * time.Millisecond)
	}

	// 给 worker 时间退出
	time.Sleep(500 * time.Millisecond)

	// 收集输出
	output := collectOutput(".")

	// 对比
	if cmpOutput(output, correct) {
		fmt.Println("=== PASS: 输出匹配 ===")
	} else {
		t.Fatalf("输出不匹配\n期望: %v\n实际: %v", correct, output)
	}

	// 清理中间文件
	cleanupFiles()
}

// 单机顺序生成正确结果
func computeCorrect(files []string) []string {
	kva := []KeyValue{}
	for _, f := range files {
		content, _ := os.ReadFile(f)
		kva = append(kva, wcMap(f, string(content))...)
	}

	sort.Slice(kva, func(i, j int) bool {
		return kva[i].Key < kva[j].Key
	})

	result := []string{}
	i := 0
	for i < len(kva) {
		j := i + 1
		for j < len(kva) && kva[j].Key == kva[i].Key {
			j++
		}
		values := []string{}
		for k := i; k < j; k++ {
			values = append(values, kva[k].Value)
		}
		output := wcReduce(kva[i].Key, values)
		result = append(result, fmt.Sprintf("%v %v", kva[i].Key, output))
		i = j
	}
	return result
}

func collectOutput(dir string) []string {
	entries, _ := os.ReadDir(dir)
	lines := []string{}
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), "mr-out-") {
			content, _ := os.ReadFile(dir + "/" + e.Name())
			for _, line := range strings.Split(string(content), "\n") {
				line = strings.TrimSpace(line)
				if line != "" {
					lines = append(lines, line)
				}
			}
		}
	}
	sort.Strings(lines)
	return lines
}

func cmpOutput(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func cleanupFiles() {
	entries, _ := os.ReadDir(".")
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), "mr-") || strings.HasPrefix(e.Name(), "mr-tmp-") {
			os.Remove(e.Name())
		}
	}
}
