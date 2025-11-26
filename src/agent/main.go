package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"log"
	"os"
	"os/signal"
	"time"

	"github.com/google/uuid"
	_ "github.com/lib/pq"
	"github.com/shirou/gopsutil/cpu"
	"github.com/shirou/gopsutil/mem"
	"github.com/streadway/amqp"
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
	NodeID   string
	NodeName string
	CPU      CPUData
	Memory   MemoryData
	When     time.Time
}

var (
	rabbitURL   string
	databaseURL string
	nodeName    string
)

const INIT_SQL_PATH = "/sql/init.sql"
const INSERT_UPTIME_SQL_PATH = "/sql/insert_uptime.sql"

var INIT_SQL string
var INSERT_UPTIME_SQL string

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

func getNodeData(nodeID, nodeName string) NodeData {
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
		if index < len(cpuData.Cores) {
			cpuData.Cores[index].UsedPercent = value
		}
	}

	data.CPU = cpuData
	data.NodeID = nodeID
	data.NodeName = nodeName
	data.When = time.Now()
	return data
}

func attemptElection(db *sql.DB, nodeID string, nodeName string, leaderStale time.Duration) (becameLeader bool, err error) {
	tx, err := db.Begin()
	if err != nil {
		return false, err
	}
	defer tx.Rollback()

	var leaderID sql.NullString
	var lastHeartbeat sql.NullTime

	row := tx.QueryRow(`select id, last_heartbeat from nodes where is_leader for update`)
	switch err := row.Scan(&leaderID, &lastHeartbeat); err {
	case sql.ErrNoRows:
		_, err := tx.Exec(`update nodes set is_leader = false where is_leader = true`)
		if err != nil {
			return false, err
		}
		_, err = tx.Exec(`update nodes set is_leader = true where id = $1`, nodeID)
		if err != nil {
			return false, err
		}
		if err := tx.Commit(); err != nil {
			return false, err
		}
		return true, nil
	case nil:
		if lastHeartbeat.Valid {
			if time.Since(lastHeartbeat.Time) > leaderStale {
				log.Printf("[%s:%s] heartbeat", nodeID, nodeName)
				_, err := tx.Exec(`update nodes set is_leader = false where is_leader = true`)
				if err != nil {
					return false, err
				}
				_, err = tx.Exec(`update nodes set is_leader = true where id = $1`, nodeID)
				if err != nil {
					return false, err
				}
				if err := tx.Commit(); err != nil {
					return false, err
				}
				return true, nil
			}
		}
		return false, nil
	default:
		return false, err
	}
}

func publishMetrics(conn *amqp.Connection, queueName string, data NodeData) error {
	ch, err := conn.Channel()
	if err != nil {
		return err
	}
	defer ch.Close()

	_, err = ch.QueueDeclare(
		queueName,
		true,  // durable
		false, // delete when unused
		false, // exclusive
		false, // noWait
		nil,
	)
	if err != nil {
		return err
	}

	bodyBytes, err := json.Marshal(data)
	if err != nil {
		return err
	}

	err = ch.Publish(
		"",
		queueName,
		false,
		false,
		amqp.Publishing{
			ContentType: "application/json",
			Body:        bodyBytes,
			Timestamp:   time.Now(),
		},
	)
	return err
}

func saveMetrics(db *sql.DB, data NodeData) error {
    var cpuTotal float64

    for _, core := range data.CPU.Cores {
        cpuTotal += core.UsedPercent
    }

    _, err := db.Exec(`
        insert into metrics (node_id, cpu_usage, gpu_usage, mem_usage, created_at)
        values ($1, $2, $3, $4, now())
    `,
        data.NodeID,
        cpuTotal,
        0, // ainda nao coleta GPU
        data.Memory.UsedPercent,
    )

    return err
}

func startMetricsConsumer(ctx context.Context, conn *amqp.Connection, db *sql.DB) {
    ch, err := conn.Channel()
    if err != nil {
        log.Printf("metrics channel err: %v", err)
        return
    }

    _, err = ch.QueueDeclare("metrics", true, false, false, false, nil)
    if err != nil {
        log.Printf("metrics queue declare err: %v", err)
        return
    }

    msgs, err := ch.Consume("metrics", "", false, false, false, false, nil)
    if err != nil {
        log.Printf("metrics consume err: %v", err)
        return
    }

    go func() {
        for {
            select {
            case <-ctx.Done():
                return
            case d := <-msgs:
                var data NodeData
                if err := json.Unmarshal(d.Body, &data); err != nil {
                    log.Printf("invalid metrics json: %v", err)
                    d.Ack(false)
                    continue
                }

                if err := saveMetrics(db, data); err != nil {
                    log.Printf("save metrics err: %v", err)
                }
                d.Ack(false)
            }
        }
    }()
}

func startCommandConsumer(ctx context.Context, conn *amqp.Connection, queueName string, replyQueue string, nodeID, nodeName string) {
	ch, err := conn.Channel()
	if err != nil {
		log.Printf("rabbit channel err: %v", err)
		return
	}
	_, err = ch.QueueDeclare(queueName, true, false, false, false, nil)
	if err != nil {
		log.Printf("queue declare err: %v", err)
		return
	}

	msgs, err := ch.Consume(queueName, "", false, false, false, false, nil)
	if err != nil {
		log.Printf("consume err: %v", err)
		return
	}

	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case d, ok := <-msgs:
				if !ok {
					return
				}
				target := string(d.Body)
				if target == "all" || target == nodeID {
					data := getNodeData(nodeID, nodeName)
					if err := publishMetrics(conn, replyQueue, data); err != nil {
						log.Printf("publish metrics err: %v", err)
					}
					log.Printf("[%s:%s] published it's metrics", nodeID, nodeName)
				}
				d.Ack(false)
			}
		}
	}()
}

func startCoordinatorLoop(ctx context.Context, db *sql.DB, conn *amqp.Connection, nodeID string) {
    ticker := time.NewTicker(30 * time.Second)

    go func() {
        for {
            select {
            case <-ctx.Done():
                return
            case <-ticker.C:
                var isLeader bool
                err := db.QueryRow(`select is_leader from nodes where id = $1`, nodeID).Scan(&isLeader)
                if err != nil {
                    continue
                }

                if !isLeader {
                    continue
                }

                ch, err := conn.Channel()
                if err != nil {
                    log.Printf("coordinator channel err: %v", err)
                    continue
                }

                ch.Publish("", "collect_requests", false, false, amqp.Publishing{
                    ContentType: "text/plain",
                    Body:        []byte("all"),
                })

                log.Printf("[COORDINATOR] requested collection from all nodes")
                ch.Close()
            }
        }
    }()
}

func main() {
	rabbitURL = ensureDotEnv("RABBITMQ_URL")
	databaseURL = ensureDotEnv("DATABASE_URL")
	nodeName = ensureDotEnv("NODE_NAME")

	INIT_SQL = readFile(INIT_SQL_PATH)
	INSERT_UPTIME_SQL = readFile(INSERT_UPTIME_SQL_PATH)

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

	rabbitConn, err := amqp.Dial(rabbitURL)
	if err != nil {
		log.Fatalf("failed to connect to rabbitmq: %v", err)
	}
	defer rabbitConn.Close()

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt)
	defer cancel()

	_, err = db.Exec(INSERT_UPTIME_SQL, nodeID, nodeName, int64(0))
	if err != nil {
		log.Fatalf("initial insert uptime err: %v", err)
	}

	go func() {
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				uptime := int64(time.Since(startTime).Seconds())
				_, err := db.Exec(INSERT_UPTIME_SQL, nodeID, nodeName, uptime)
				if err != nil {
					log.Printf("heartbeat db err: %v", err)
				}
				log.Printf("[%s:%s] heartbeat", nodeID, nodeName)
			}
		}
	}()

	go func() {
		ticker := time.NewTicker(7 * time.Second)
		defer ticker.Stop()
		leaderStale := 15 * time.Second
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				became, err := attemptElection(db, nodeID, nodeName, leaderStale)
				if err != nil {
					log.Printf("election err: %v", err)
				} else if became {
					log.Printf("[%s:%s] became leader", nodeID, nodeName)
				}
			}
		}
	}()

	startCommandConsumer(ctx, rabbitConn, "collect_requests", "metrics", nodeID, nodeName)

	startMetricsConsumer(ctx, rabbitConn, db)

	startCoordinatorLoop(ctx, db, rabbitConn, nodeID)

	<-ctx.Done()
	log.Println("shutting down")
}
