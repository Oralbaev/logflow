package main

import (
	"fmt"
	"github.com/Oralbaev/logflow/internal/logflow"
	"log"
)

func main() {
	service := logflow.NewService(logflow.LogProcessor{})
	if err := service.Start(3, 5); err != nil {
		log.Fatal(err)
	}
	defer service.Shutdown()
	batches := [][]string{
		{"2026-10-16 10:00:00 INFO Server started", "2026-10-16 10:01:00 ERROR Database connection failed"},
		{"2026-10-16 10:02:00 WARN High memory usage", "2026-10-16 10:03:00 INFO Request completed"},
		{"2026-10-16 10:04:00 ERROR Request timeout"},
	}
	var ids []int
	for _, logs := range batches {
		task, err := service.CreateTask(logs)
		if err != nil {
			log.Print(err)
			return
		}
		if err := service.Submit(task.ID); err != nil {
			log.Print(err)
			return
		}
		ids = append(ids, task.ID)
		fmt.Printf("Task %d accepted\n", task.ID)
	}
	service.Shutdown()
	for _, id := range ids {
		task, err := service.GetTask(id)
		if err != nil {
			log.Print(err)
			continue
		}
		fmt.Printf("Task %d: %s\n", id, task.Status)
		if task.Result != nil {
			r := task.Result
			fmt.Printf("  Total: %d, INFO: %d, WARN: %d, ERROR: %d, Error rate: %.2f%%\n", r.Total, r.InfoCount, r.WarnCount, r.ErrorCount, r.ErrorRate)
		} else {
			fmt.Printf("  Error: %s\n", task.Error)
		}
	}
}
