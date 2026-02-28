package main

import (
	"fmt"
	"go-mqtt-server/mqtt"
	"os"
)

const MQTT_HOST = "127.0.0.1"
const MQTT_PORT = 1883

func main() {
	fmt.Println("Initializing")

	// server, err := net.Listen("tcp", fmt.Sprintf("%s:%d", MQTT_HOST, MQTT_PORT))
	// if err != nil {
	// 	fmt.Println("Error on listening:", err.Error())
	// 	os.Exit(-1)
	// }
	// defer server.Close()
	// fmt.Println("Listening on 127.0.0.1:1883")

	var err error
	var server mqtt.MQTTServer
	err = server.Init(MQTT_HOST, uint16(MQTT_PORT))
	if err != nil {
		fmt.Println("Error on initializing: ", err.Error())
		os.Exit(-1)
	}
	fmt.Println("Start MQTT server")
	err = server.Start()
	if err != nil {
		fmt.Println("Error on starting: ", err.Error())
		os.Exit(-1)
	}
	defer server.Stop()
	fmt.Println("Listening on ", server.Address)

	for {
		client, err := server.Accept()
		if err != nil {
			fmt.Println("Error on accepting:", err.Error())
			os.Exit(-2)
		}
		go server.HandleClient(client)
	}
}
