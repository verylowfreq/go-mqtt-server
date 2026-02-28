package mqtt

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"net"
	"sync"
	"time"
)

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

const (
	MQTT_CONNECT_ACCEPTED              = 0
	MQTT_CONNECT_REFUSED_VERSION       = 1
	MQTT_CONNECT_REFUSED_IDENFITIFER   = 2
	MQTT_CONNECT_REFUSED_UNAVAILABLE   = 3
	MQTT_CONNECT_REFUSED_BADUSER       = 4
	MQTT_CONNECT_REFUSED_NOTAUTHORIZED = 5
)

type MQTTClient struct {
	ClientID       string
	UserName       string
	Password       string
	KeepAliveTimer uint16
	ConnectedAt    time.Time

	TcpConnection      net.Conn
	TcpConnectionMutex sync.Mutex

	SubscribedTopics []string

	OutboundChannel chan []byte
}

type MQTTServer struct {
	Host    string
	Port    uint16
	Address string

	TcpListener net.Listener

	Clients []*MQTTClient
}

func (s *MQTTServer) Init(host string, port uint16) error {
	s.Host = host
	s.Port = port
	s.Address = fmt.Sprintf("%s:%d", s.Host, s.Port)
	return nil
}

func (s *MQTTServer) Start() error {
	var err error
	s.TcpListener, err = net.Listen("tcp", s.Address)
	if err != nil {
		return err
	}

	return nil
}

func (s *MQTTServer) Accept() (*MQTTClient, error) {
	var err error
	var client *MQTTClient
	conn, err := s.TcpListener.Accept()
	if err != nil {
		return nil, err
	}
	client, err = s.NewClient(conn)
	if err != nil {
		return nil, err
	}
	return client, nil
}

func (s *MQTTServer) Stop() error {
	err := s.TcpListener.Close()
	return err
}

func (s *MQTTServer) NewClient(conn net.Conn) (*MQTTClient, error) {
	var c MQTTClient
	c.TcpConnection = conn
	c.OutboundChannel = make(chan []byte)
	s.Clients = append(s.Clients, &c)
	return &c, nil
}

func (c *MQTTClient) UpdateClientInfo(d MQTTConnectData) error {
	c.ClientID = d.ClientID
	c.UserName = d.UserName
	c.Password = d.Password
	c.KeepAliveTimer = d.KeepAliveTimer
	c.ConnectedAt = time.Now()
	return nil
}

func (s *MQTTServer) SendCONNACK(conn net.Conn, code uint8) error {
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

func (s *MQTTServer) SendSUBACK(conn net.Conn, messageID uint16, d SubscribeData) error {
	var err error
	resp_bytes := make([]byte, 2+2+len(d.Topics))
	resp_bytes[0] = byte(MQTT_TYPE_SUBACK << 4)
	resp_bytes[1] = byte(2 + len(d.Topics))
	resp_bytes[2] = byte(messageID >> 8)
	resp_bytes[3] = byte(messageID & 0xff)
	for i := range len(d.Topics) {
		resp_bytes[4+i] = 0
	}
	fmt.Println("Send SUBACK:", resp_bytes)
	_, err = conn.Write(resp_bytes)
	if err != nil {
		return err
	}
	return nil
}

type FixedHeader struct {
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

type SubscribeData struct {
	MessageID uint16
	Topics    []struct {
		TopicName string
		QoSLevel  uint8
	}
}

type PublishData struct {
	TopicName string
	QoSLevel  uint8
	MessageID uint16
	Payload   []byte
}

func parseFixedHeader(stream io.Reader) (FixedHeader, error) {
	var err error
	var byte0 uint8
	err = binary.Read(stream, binary.BigEndian, &byte0)
	if err != nil {
		return FixedHeader{}, err
	}
	header := FixedHeader{
		MessageType:  byte0 >> 4,
		DupFlag:      byte0&0x08 != 0,
		QoSLevel:     (byte0 >> 1) & 0x03,
		RetainFlag:   byte0&0x02 != 0,
		RemainLength: 0,
	}
	for i := range 4 {
		var b uint8
		err = binary.Read(stream, binary.BigEndian, &b)
		if err != nil {
			return FixedHeader{}, err
		}
		header.RemainLength += uint16(b&0x7f) * uint16(math.Pow(128, float64(i)))
		if b < 0x80 {
			break
		}
	}
	return header, nil
}

func parseSubscribeData(s io.Reader, header FixedHeader) (SubscribeData, error) {
	var d SubscribeData
	var err error
	if header.RemainLength < 2 {
		return d, fmt.Errorf("invalid SUBSCRIBE remaining length: %d", header.RemainLength)
	}
	err = binary.Read(s, binary.BigEndian, &d.MessageID)
	if err != nil {
		return d, err
	}
	var buf = make([]byte, header.RemainLength-2)
	_, err = io.ReadFull(s, buf)
	if err != nil {
		return d, err
	}
	bufstream := bytes.NewReader(buf)
	for bufstream.Len() > 0 {
		var topic string
		var qos uint8
		topic, _, err = readUTF8String(bufstream)
		if err != nil {
			if err == io.EOF {
				return d, nil
			}
			return d, err
		}
		err = binary.Read(bufstream, binary.BigEndian, &qos)
		if err != nil {
			return d, err
		}
		d.Topics = append(d.Topics, struct {
			TopicName string
			QoSLevel  uint8
		}{topic, qos})

	}
	return d, nil
}

func parsePublishData(stream io.Reader, header FixedHeader) (PublishData, error) {
	var err error
	var d PublishData
	var topicname_bytes int
	d.TopicName, topicname_bytes, err = readUTF8String(stream)
	if err != nil {
		return d, err
	}
	payload_length := int(header.RemainLength) - topicname_bytes
	buf := make([]byte, payload_length)
	_, err = io.ReadFull(stream, buf)
	if err != nil {
		return d, err
	}
	d.Payload = buf
	return d, nil
}

func (s *MQTTServer) DisconnectClient(client *MQTTClient) {
	client.TcpConnection.Close()
	for i := range s.Clients {
		if s.Clients[i].ClientID == client.ClientID {
			s.Clients = append(s.Clients[:i], s.Clients[i+1:]...)
			break
		}
	}
}

func (s *MQTTServer) HandleClientIncome(client *MQTTClient, reader io.Reader) {
	defer s.DisconnectClient(client)

	for {
		var err error
		var header FixedHeader

		header, err = parseFixedHeader(reader)
		if err != nil {
			fmt.Println("Error on parsing fixed header: ", err.Error())
			if err == io.EOF {
				fmt.Println("EOF. Connection closed.")
			}
			return
		}
		client.TcpConnectionMutex.Lock()

		fmt.Println("Header:", header)

		err = handleMQTTRequest(s, client, reader, header)
		if err != nil {
			fmt.Println("Error on handling packet:", err.Error())
		}
		client.TcpConnectionMutex.Unlock()
	}
}

func (s *MQTTServer) HandleClientOutbound(client *MQTTClient, writer *bufio.Writer) {
	for sendBytes := range client.OutboundChannel {
		client.TcpConnectionMutex.Lock()
		_, err := writer.Write(sendBytes)
		if err == nil {
			writer.Flush()
		}
		client.TcpConnectionMutex.Unlock()
		if err != nil {
			fmt.Println("Error on sending: ", err.Error())
			return
		}
	}
}

func (s *MQTTServer) HandleClient(client *MQTTClient) {
	reader := bufio.NewReader(client.TcpConnection)
	writer := bufio.NewWriter(client.TcpConnection)

	go s.HandleClientIncome(client, reader)
	go s.HandleClientOutbound(client, writer)
}

func handleMQTTRequest(server *MQTTServer, client *MQTTClient, stream io.Reader, header FixedHeader) error {
	switch header.MessageType {
	case MQTT_TYPE_CONNECT:
		{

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

			conndata.ClientID, _, err = readUTF8String(stream)
			if err != nil {
				return err
			}

			if conndata.WillFlag {
				conndata.WillTopic, _, err = readUTF8String(stream)
				if err != nil {
					return err
				}
				conndata.WillMessage, _, err = readUTF8String(stream)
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

			err = client.UpdateClientInfo(conndata)
			if err != nil {
				return err
			}
			fmt.Println("Current Clients: ", server.Clients)
			err = server.SendCONNACK(client.TcpConnection, 0x00)
			if err != nil {
				return err
			}

			// err = sendCONNACK(conn, 0x00)
			// if err != nil {
			// 	return err
			// }

			return nil
		}
	case MQTT_TYPE_SUBSCRIBE:
		{

			d, err := parseSubscribeData(stream, header)
			if err != nil {
				return err
			}
			fmt.Println("Subscribe data: ", d)
			for _, topic := range d.Topics {
				client.SubscribedTopics = append(client.SubscribedTopics, topic.TopicName)
			}
			fmt.Println("Topic subscribed: ", client.SubscribedTopics)

			err = server.SendSUBACK(client.TcpConnection, d.MessageID, d)

			return nil
		}

	case MQTT_TYPE_PUBLISH:
		{
			d, err := parsePublishData(stream, header)
			if err != nil {
				return err
			}
			fmt.Println("Publish: ", d)
			fmt.Printf("Topic \"%s\": Payload \"%s\"\r\n", d.TopicName, string(d.Payload))
			return nil
		}
	default:
		{
			return nil
		}
	}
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

func readUTF8String(r io.Reader) (string, int, error) {
	n16, err := readU16(r)
	if err != nil {
		return "", 0, err
	}
	b, err := readBytes(r, int(n16))
	if err != nil {
		return "", 2, err
	}
	return string(b), int(n16 + 2), nil
}
