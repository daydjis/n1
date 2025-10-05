package main

import (
	"sort"
	"strconv"
	"strings"
	"sync"
)

type job func(in, out chan interface{})

var md5Mutex = &sync.Mutex{}

func ExecutePipeline(jobs ...job) {
	var in chan interface{}
	wg := &sync.WaitGroup{}

	for _, j := range jobs {
		out := make(chan interface{})
		wg.Add(1)

		go func(in, out chan interface{}, j job) {
			defer wg.Done()

			j(in, out)

			close(out)
		}(in, out, j)

		in = out
	}

	wg.Wait()
}

func SingleHash(in, out chan interface{}) {
	wg := &sync.WaitGroup{}

	for val := range in {
		dataStr := ""
		switch v := val.(type) {
		case int:
			dataStr = strconv.Itoa(v)
		case string:
			dataStr = v
		default:

			dataStr = ""
		}

		wg.Add(1)
		go func(data string) {
			defer wg.Done()

			var crc32Data string
			var crc32Md5 string

			ch1 := make(chan string)
			ch2 := make(chan string)

			go func(d string, res chan<- string) {
				res <- DataSignerCrc32(d)
			}(data, ch1)

			go func(d string, res chan<- string) {
				md5Mutex.Lock()
				md5 := DataSignerMd5(d)
				md5Mutex.Unlock()

				res <- DataSignerCrc32(md5)
			}(data, ch2)

			crc32Data = <-ch1
			crc32Md5 = <-ch2

			out <- crc32Data + "~" + crc32Md5
		}(dataStr)
	}

	wg.Wait()
}

func MultiHash(in, out chan interface{}) {
	wg := &sync.WaitGroup{}

	for val := range in {
		dataStr, ok := val.(string)
		if !ok {
			continue
		}

		wg.Add(1)
		go func(data string) {
			defer wg.Done()

			results := make([]string, 6)
			innerWg := &sync.WaitGroup{}
			innerWg.Add(6)

			for th := 0; th < 6; th++ {
				thCopy := th
				go func(idx int) {
					defer innerWg.Done()
					payload := strconv.Itoa(idx) + data
					results[idx] = DataSignerCrc32(payload)
				}(thCopy)
			}

			innerWg.Wait()

			out <- strings.Join(results, "")
		}(dataStr)
	}

	wg.Wait()
}

func CombineResults(in, out chan interface{}) {
	var results []string
	for val := range in {
		if s, ok := val.(string); ok {
			results = append(results, s)
		}
	}

	sort.Strings(results)
	out <- strings.Join(results, "_")
}
