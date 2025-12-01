package main

import (
	"log"
	"net"
)

type UdpData struct {
	buf  []byte
	con  net.PacketConn
	addr net.Addr
}

func startGoPool(c <-chan UdpData) {
	for range 10 {
		go func() {
			for conn := range c {
				hadleConn(conn)
			}
		}()
	}
}

func hadleConn(conn UdpData) {
	log.Println("Handle conn")
	_, err := conn.con.WriteTo(conn.buf, conn.addr)
	if err != nil {
		log.Println(err.Error())
	}
}

func run() error {
	l, err := net.ListenPacket("udp", ":2000")
	if err != nil {
		return err
	}

	defer func() {
		if err := l.Close(); err != nil {
			log.Println(err.Error())
		}
	}()

	ch := make(chan UdpData)
	startGoPool(ch)
	log.Println("Start listen")

	for {
		buf := make([]byte, 1024)
		n, a, err := l.ReadFrom(buf)
		if err != nil {
			log.Println(err.Error())
		}

		data := UdpData{
			buf:  buf[:n],
			con:  l,
			addr: a,
		}
		ch <- data
	}
}

func main() {
	if err := run(); err != nil {
		log.Fatalln(err.Error())
	}
}
