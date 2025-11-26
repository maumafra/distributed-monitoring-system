module github.com/maumafra/distributed-monitoring-system

go 1.24.0

toolchain go1.24.6

require (
	github.com/google/uuid v1.4.0
	github.com/lib/pq v1.10.9
	github.com/shirou/gopsutil v3.21.11+incompatible
	github.com/streadway/amqp v1.1.0
)

require github.com/stretchr/testify v1.11.1 // indirect

// gopsutil
require (
	github.com/go-ole/go-ole v1.2.6 // indirect
	github.com/tklauser/go-sysconf v0.3.16 // indirect
	github.com/tklauser/numcpus v0.11.0 // indirect
	github.com/yusufpapurcu/wmi v1.2.4 // indirect
	golang.org/x/sys v0.38.0 // indirect
)
