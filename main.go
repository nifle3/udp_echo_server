package main

import (
	"context"
	"log"
	"net"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"
)

type UdpData struct {
	buf  []byte
	con  net.PacketConn
	addr net.Addr
}

func startGoPool(c <-chan UdpData, wg *sync.WaitGroup) {
	for range 10 {
		wg.Go(func() {
			for conn := range c {
				hadleConn(conn)
			}
		})
	}
}

func hadleConn(conn UdpData) {
	_, err := conn.con.WriteTo(conn.buf, conn.addr)
	if err != nil {
		log.Println(err.Error())
	}
	log.Println("Handle conn")
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	l, err := net.ListenPacket("udp", ":2004")
	if err != nil {
		return err
	}

	defer func() {
		if err := l.Close(); err != nil {
			log.Println(err.Error())
		}
	}()

	ch := make(chan UdpData)
	var wg sync.WaitGroup
	startGoPool(ch, &wg)
	go read(ch, ctx, l)
	<-ctx.Done()
	log.Println("Signal received waiting")
	wg.Wait()
	return nil
}

func read(ch chan<- UdpData, ctx context.Context, l net.PacketConn) {
	log.Println("Start listen")

	for {
		select {
		case <-ctx.Done():
			close(ch)
			log.Println("Channel closed")
			return
		default:
			l.SetReadDeadline(time.Now().Add(time.Second * 5))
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
}

func main() {
	if err := run(); err != nil {
		log.Fatalln(err.Error())
	}
}
