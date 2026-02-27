package main

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"os"
)

const MQTT_HOST = "127.0.0.1"
const MQTT_PROT = 1883
const (
	MQTT_TYPE_RESERVED_0  = 0
	MQTT_TYPE_CONNECT     = 1
	MQTT_TYPE_CONNACK     = 2
	MQTT_TYPE_PUBLISH     = 3
	MQTT_TYPE_PUBACK      = 4
	MQTT_TYPE_PUBREC      = 5
	MQTT_TYPE_PUBREL      = 6
	MQTT_TYPE_PUBCOMP     = 7
	MQTT_TYPE_SUBSCRIBE   = 8
	MQTT_TYPE_SUBACK      = 9
	MQTT_TYPE_UNSUBSCRIBE = 10
	MQTT_TYPE_UNSUBACK    = 11
	MQTT_TYPE_PINGREQ     = 12
	MQTT_TYPE_PINGRESP    = 13
	MQTT_TYPE_DISCONNECT  = 14
	MQTT_TYPE_RESERVED_15 = 15
)

func main() {
	fmt.Println("Start")

	server, err := net.Listen("tcp", "127.0.0.1:1883")
	if err != nil {
		fmt.Println("Error on listening:", err.Error())
		os.Exit(-1)
	}
	defer server.Close()
	fmt.Println("Listening on 127.0.0.1:1883")

	for {
		conn, err := server.Accept()
		if err != nil {
			fmt.Println("Erro on accepting:", err.Error())
			os.Exit(-2)
		}
		go handleClient(conn)
	}
}

type MQTTHeader struct {
	MessageType  uint8
	DupFlag      bool
	QoSLevel     uint8
	RetainFlag   bool
	RemainLength uint16
}

type MQTTConnectData struct {
	ProtocolName     string
	ProtocolVersion  uint8
	UserNameFlag     bool
	PasswordFlag     bool
	WillRetainFlag   bool
	WillQoSLevel     uint8
	WillFlag         bool
	CleanSessionFlag bool
	Reserved_0       bool
	KeepAliveTimer   uint16

	ClientID    string
	WillTopic   string
	WillMessage string
	UserName    string
	Password    string
}

func handleClient(conn net.Conn) {
	buf := make([]byte, 1024)
	len, err := conn.Read(buf)
	if err != nil {
		fmt.Println("Error on reading:", err.Error())
	} else {
		fmt.Println("Read len =", len)
		fmt.Printf("% x\n", buf[0:len])

		reader := bytes.NewReader(buf)
		var b0 uint8
		var b1 uint8
		binary.Read(reader, binary.BigEndian, &b0)
		binary.Read(reader, binary.BigEndian, &b1)

		var header MQTTHeader
		header.MessageType = uint8(b0 >> 4)
		header.DupFlag = bool((b0 & 0x08) != 0)
		header.QoSLevel = uint8((b0 >> 1) & 0x03)
		header.RetainFlag = bool((b0 & 0x01) != 0)
		header.RemainLength = uint16(b1)

		fmt.Println("Header:", header)

		err = handleMQTTRequest(conn, reader, header)
		if err != nil {
			fmt.Println("Error on handling packet:", err.Error())
		}
	}
	// conn.Close()
}

func handleMQTTRequest(conn net.Conn, stream io.Reader, header MQTTHeader) error {
	if header.MessageType == MQTT_TYPE_CONNECT {
		var err error
		var conndata MQTTConnectData
		var protocol_name_len uint16
		binary.Read(stream, binary.BigEndian, &protocol_name_len)
		protocol_name_bytes := make([]byte, protocol_name_len)
		binary.Read(stream, binary.BigEndian, &protocol_name_bytes)
		conndata.ProtocolName = string(protocol_name_bytes)
		binary.Read(stream, binary.BigEndian, &conndata.ProtocolVersion)
		var b0 uint8
		binary.Read(stream, binary.BigEndian, &b0)
		conndata.UserNameFlag = bool(b0&0x80 != 0)
		conndata.PasswordFlag = bool(b0&0x40 != 0)
		conndata.WillRetainFlag = bool(b0&0x20 != 0)
		conndata.WillQoSLevel = uint8((b0 >> 3) & 0x03)
		conndata.WillFlag = bool(b0&0x04 != 0)
		conndata.CleanSessionFlag = bool(b0&0x02 != 0)
		conndata.Reserved_0 = bool(b0&0x01 != 0)
		binary.Read(stream, binary.BigEndian, &conndata.KeepAliveTimer)

		conndata.ClientID, err = readUTF8String(stream)
		if err != nil {
			return err
		}

		if conndata.WillFlag {
			conndata.WillTopic, err = readUTF8String(stream)
			if err != nil {
				return err
			}
			conndata.WillMessage, err = readUTF8String(stream)
			if err != nil {
				return err
			}
		}

		if conndata.UserNameFlag {
			var username_len uint16
			binary.Read(stream, binary.BigEndian, &username_len)
			username_bytes := make([]byte, username_len)
			binary.Read(stream, binary.BigEndian, &username_bytes)
			conndata.UserName = string(username_bytes)
		}
		if conndata.PasswordFlag {
			var password_len uint16
			binary.Read(stream, binary.BigEndian, &password_len)
			password_bytes := make([]byte, password_len)
			binary.Read(stream, binary.BigEndian, &password_bytes)
			conndata.Password = string(password_bytes)
		}

		fmt.Println("CONNECT data:", conndata)

		err = sendCONNACK(conn, 0x00)
		if err != nil {
			return err
		}

		return nil
	}

	return nil
}

func sendCONNACK(conn net.Conn, code uint8) error {
	var err error
	var b0 = uint8(MQTT_TYPE_CONNACK << 4)
	var b1 = 2
	var b2 = 0x00
	var b3 = code
	resp_bytes := make([]byte, 4)
	resp_bytes[0] = byte(b0)
	resp_bytes[1] = byte(b1)
	resp_bytes[2] = byte(b2)
	resp_bytes[3] = byte(b3)
	fmt.Println("Send CONNACK:", resp_bytes)
	_, err = conn.Write(resp_bytes)
	if err != nil {
		return err
	}

	return nil
}

func readU16(r io.Reader) (uint16, error) {
	var v uint16
	err := binary.Read(r, binary.BigEndian, &v)
	if err != nil {
		return 0, err
	}
	return v, nil
}

func readBytes(r io.Reader, n int) ([]byte, error) {
	b := make([]byte, n)
	_, err := io.ReadFull(r, b)
	if err != nil {
		return nil, err
	}
	return b, nil
}

func readUTF8String(r io.Reader) (string, error) {
	n16, err := readU16(r)
	if err != nil {
		return "", err
	}
	b, err := readBytes(r, int(n16))
	if err != nil {
		return "", err
	}
	return string(b), nil
}
