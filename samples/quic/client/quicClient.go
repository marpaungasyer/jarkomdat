package main

import (
	"bufio"
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"sync"

	"github.com/quic-go/quic-go"
)

const (
	serverIP          = "127.0.0.1"
	serverPort        = "54321"
	serverType        = "udp4"
	bufferSize        = 2048
	appLayerProto     = "jarkom-quic-sample-asyer"
	sslKeyLogFileName = "ssl-key.log"
)

func main() {

	sslKeyLogFile, err := os.Create(sslKeyLogFileName)
	if err != nil {
		log.Fatalln(err)
	}
	defer sslKeyLogFile.Close()

	fmt.Printf("QUIC Client Socket Program Example in Go\n")

	tlsConfig := &tls.Config{
		InsecureSkipVerify: true,
		NextProtos:         []string{appLayerProto},
		KeyLogWriter:       sslKeyLogFile,
	}
	connection, err := quic.DialAddr(context.Background(), net.JoinHostPort(serverIP, serverPort), tlsConfig, &quic.Config{})
	if err != nil {
		log.Fatalln(err)
	}

	defer connection.CloseWithError(0x0, "No Error")

	fmt.Printf("[quic] Dialling from %s to %s\n", connection.LocalAddr(), connection.RemoteAddr())

	fmt.Printf("[quic] Input message to be sent to server: ")
	message, err := bufio.NewReader(os.Stdin).ReadString('\n')
	if err != nil {
		log.Fatalln(err)
	}
	var wg sync.WaitGroup
	wg.Add(2)

	sendOnNewStream := func(msg string){
		defer wg.Done()

		// Membuka Stream didalam koneksi QUIC yang sudah ada
		stream, err := connection.OpenStreamSync(context.Background())
		if err != nil {
			log.Fatalln(err)
		}
		fmt.Printf("[quic] Opened bidirectional stream %d to %s\n", stream.StreamID(), connection.RemoteAddr())

		// Mengirim pesan
		fmt.Printf("[quic] [Stream ID: %d] Sending message '%s'\n", stream.StreamID(), message)
		_, err = stream.Write([]byte(message))
		if err != nil {
			log.Fatalln(err)
		}

		// Menutup write dari stream, agar server tau pengiriman sudah selesai
		_ = stream.Close()

		// Buffer untuk menampung balasan server
		fmt.Printf("[quic] Creating receive buffer of size %d\n", bufferSize)
		receiveBuffer := make([]byte, bufferSize)
		receiveLength, err := stream.Read(receiveBuffer)
		if err != nil && err != io.EOF {
			log.Fatalln(err)
		}

		response := receiveBuffer[:receiveLength]
		fmt.Printf("[quic] [Stream ID: %d] Received message: '%s'\n", stream.StreamID(), response)
	}
	go sendOnNewStream(message)
	go sendOnNewStream(message)

	wg.Wait()


}
