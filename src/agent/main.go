package main

import (
	"context"
	"database/sql"
	"log"
	"os"
	"os/signal"
	"time"

	"github.com/google/uuid"
	_ "github.com/lib/pq"
	"github.com/shirou/gopsutil/cpu"
	"github.com/shirou/gopsutil/mem"
)

type CPUCoreData struct {
	CPU         int32
	CoreID      string
	UsedPercent float64
	VendorID    string
	Family      string
	Model       string
	Mhz         float64
	Cores       int32
}

type CPUData struct {
	PhysicalCoresCount int
	LogicalCoresCount  int
	Cores              []CPUCoreData
}

type MemoryData struct {
	Total       uint64
	Free        uint64
	UsedPercent float64
}

type NodeData struct {
	CPU CPUData
	//GPU    GPUData
	//Disk	DiskData
	//Temperature	TemperatureData
	Memory MemoryData
}

var (
	rabbitURL   string
	databaseURL string
	nodeName    string
)

const INIT_SQL_PATH = "../sql/init.sql"
const INSERT_UPTIME_SQL_PATH = "../sql/insert_uptime.sql"

const INIT_SQL = readFile(INIT_SQL_PATH)
const INSERT_UPTIME_SQL = readFile(INSERT_UPTIME_SQL_PATH)

func ensureDotEnv(key string) string {
	value := os.Getenv(key)
	if value == "" {
		log.Fatalf("missing env for %s", key)
	}
	return value
}

func readFile(path string) string {
	contentBytes, err := os.ReadFile(path)
	if err != nil {
		log.Fatal(err)
	}
	return string(contentBytes)
}

func getNodeData() NodeData {
	var data NodeData

	// memory
	var memory MemoryData
	v, err := mem.VirtualMemory()
	if err != nil {
		log.Fatal(err)
	}
	memory.Free = v.Free
	memory.Total = v.Total
	memory.UsedPercent = v.UsedPercent
	data.Memory = memory

	// cpu
	var cpuData CPUData
	physCoreCount, err := cpu.Counts(false)
	if err != nil {
		log.Fatal(err)
	}
	cpuData.PhysicalCoresCount = physCoreCount

	logicalCoreCount, err := cpu.Counts(true)
	if err != nil {
		log.Fatal(err)
	}
	cpuData.LogicalCoresCount = logicalCoreCount

	cpuData.Cores = []CPUCoreData{}
	info, err := cpu.Info()
	if err != nil {
		log.Fatal(err)
	}
	for _, value := range info {
		var core CPUCoreData
		core.CPU = value.CPU
		core.VendorID = value.VendorID
		core.Family = value.Family
		core.Model = value.Model
		core.CoreID = value.CoreID
		core.Cores = value.Cores
		core.Mhz = value.Mhz

		cpuData.Cores = append(cpuData.Cores, core)
	}

	usePercents, err := cpu.Percent(0, true)
	if err != nil {
		log.Fatal(err)
	}
	for index, value := range usePercents {
		var core = cpuData.Cores[index]
		core.UsedPercent = value
	}

	data.CPU = cpuData
	return data
}

func heartbeatTimer(ctx context.Context, startTime time.Time) {

}

func main() {
	rabbitURL = ensureDotEnv("RABBITMQ_URL")
	databaseURL = ensureDotEnv("DATABASE_URL")
	nodeName = ensureDotEnv("NODE_NAME")

	nodeID := uuid.New().String()
	startTime := time.Now()

	db, err := sql.Open("postgres", databaseURL)
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	if _, err := db.Exec(INIT_SQL); err != nil {
		log.Fatal(err)
	}

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt)
	defer cancel()

	// coroutine for heartbeat
	go func() {
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				uptime := int64(time.Since(startTime))
				_, err := db.Exec(
					INSERT_UPTIME_SQL,
					nodeID,
					nodeName,
					uptime,
				)

				if err != nil {
					log.Fatal(err)
				}
			}

		}
	}()
}
