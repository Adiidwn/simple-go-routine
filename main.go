package main

import (
	"fmt"
	"sync"
	"time"
)

// worker mengambil job dari channel `jobs` satu per satu selama masih ada, lalu kirim hasilnya ke `results`
func worker(id int, jobs <-chan int, wg *sync.WaitGroup, results chan<- string, mu *sync.Mutex, stats map[string]int) {
	defer wg.Done()

	for jobNum := range jobs {
		logLine := fmt.Sprintf("[worker-%d] log ke-%d pada %s\n", id, jobNum, time.Now().Format("15:04:05"))
		time.Sleep(1 * time.Second)
		results <- logLine

		// simulasi real case: job genap dianggap gagal, ganjil berhasil
		status := "success"
		if jobNum%2 == 0 {
			status = "failed"
		}

		// map bukan tipe data yang aman diakses bareng banyak goroutine, wajib dilindungi mutex
		mu.Lock()
		stats[status]++
		mu.Unlock()
	}
}

func main() {
	var wg sync.WaitGroup

	numWorkers := 3
	logCount := 5

	jobs := make(chan int, logCount)
	results := make(chan string, numWorkers)

	var mu sync.Mutex
	stats := map[string]int{"success": 0, "failed": 0}

	// isi jobs dengan nomor log 1..5, lalu tutup supaya worker tahu kapan berhenti mengambil job baru
	for j := 1; j <= logCount; j++ {
		jobs <- j
	}
	close(jobs)

	// semua goroutine di-launch dulu (async); tiap worker rebutan mengambil job berikutnya begitu selesai job sebelumnya
	for i := 1; i <= numWorkers; i++ {
		wg.Add(1)
		go worker(i, jobs, &wg, results, &mu, stats)

	}

	// baca channel secara konkuren supaya buffer kecil tidak menyebabkan worker blocking selamanya
	go func() {
		wg.Wait()
		close(results)
	}()

	fmt.Println("semua goroutine selesai, hasil yang diterima main:")
	seq := 0
	
	for r := range results {
		seq++
		fmt.Print(r)

	}
	

	// dibaca setelah semua worker selesai (via wg.Wait di atas), aman tanpa lock di sini
	fmt.Println("\nringkasan hasil (map dihitung via mutex):", stats)
}


