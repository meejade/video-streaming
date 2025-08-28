import io
import re
import socket
import struct

import threading
from io import BytesIO

import numpy as np
import os
import time
from datetime import datetime
from PIL import Image

UDP_PORT = 12345  # 必须和 ESP32 对上
DISCOVERY_MSG = b"who_is_server"

HOST_PORT = 8883
STREAM_PORT = 8000

image_dict = {}
addr_name = {}
client_name_addr={}
streaming_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)

def get_local_ip():
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    s.connect(("8.8.8.8", 80))
    ip = s.getsockname()[0]
    s.close()
    return ip

TIMESTAMP = datetime.now().strftime('%Y%m%d_%H%M%S')
CAMERA_PACKET_HEADER_SIZE = 12  # 2 + 1 + 1(pad) + 4 + 4
LOG_PACKET_SIZE = 16 # 2 bytes for data_type, 2 bytes for payload_size, 4 bytes for timestamp, 8 bytes for payload
IMU_PACKET_SIZE = 22  # 2 + 2 + 4 + 7 (2 bytes for data_type, 2 bytes for payload_size, 4 bytes for timestamp, 6 bytes for accelerometer, temperature and gyroscope data)
MAX_UDP_SIZE = 1400
class CameraServer:
    def __init__(self, host, port):
        super().__init__()
        self.host = host
        self.port = port
        # self.active_connection = None
        # self.active_addr = None
        # self.client_thread = None
        self.client_threads = []
        self.client_sockets = []

    def rgb565_to_rgb888(self, rgb565_bytes, width=320, height=240):
        pixels = np.frombuffer(rgb565_bytes, dtype='>u2').reshape((height, width))  # big endian
        r = ((pixels & 0xF800) >> 8)
        g = ((pixels & 0x07E0) >> 3)
        b = ((pixels & 0x001F) << 3)
        rgb888 = np.stack((r, g, b), axis=-1).astype(np.uint8)
        return rgb888

    def parse_camera_packet(self, packet_data, conn_name):
        #print("start parse_camera_packet")
        packet_header, pixformat, payload_size, timestamp = struct.unpack('<2s s x I I',
                                                                          packet_data[:CAMERA_PACKET_HEADER_SIZE])
        #print("middle parse_camera_packet: ", pixformat)
        image_data = packet_data[CAMERA_PACKET_HEADER_SIZE:CAMERA_PACKET_HEADER_SIZE + payload_size]
        #print("parse_camera_packet: ",image_data)
        # Save image to timestamped folder
        # if pixformat == b'J':  # JPEG format
        #     print("jpg")
        #     image_stream = io.BytesIO(image_data)
        #     image = Image.open(image_stream)
            #image.save(f'{TIMESTAMP}/run_{conn_name}/{timestamp}.jpg')
        # elif pixformat == b'R':  # RGB565 format
        #     print("rbg")
        #     width = 320  # set to your actual image width
        #     height = 240  # set to your actual image height
        #
        #     if len(image_data) != width * height * 2:
        #         print(
        #             f"Warning: RGB565 data size does not match expected size: {len(image_data)} bytes, expected {width * height * 2} bytes.")
        #         return None
        #
        #     # Convert RGB565 bytes to RGB888
        #     rgb_array = self.rgb565_to_rgb888(image_data, width, height)
        #     image = Image.fromarray(rgb_array, 'RGB')
            #image.save(f'{TIMESTAMP}/run_{conn_name}/{timestamp}.jpg')

        return image_data

    def send_image_via_udp(self, image_bytes, addr, sock):
        total_len = len(image_bytes)
        chunk_count = (total_len + MAX_UDP_SIZE - 1) // MAX_UDP_SIZE

        for i in range(chunk_count):
            start = i * MAX_UDP_SIZE
            end = start + MAX_UDP_SIZE
            chunk = image_bytes[start:end]
            # header: [total_chunks, chunk_index] (each 2 bytes)
            header = struct.pack('!HH', chunk_count, i)
            sock.sendto(header + chunk, addr)

    def handle_client(self, conn, addr, conn_name):
        #os.makedirs(f'{TIMESTAMP}/run_{conn_name}', exist_ok=True)
        data_buf = b''
        conn.settimeout(5)
        global image_dict, addr_name, client_name_addr, streaming_socket
        with conn:
            while True:
                try:
                    data = conn.recv(16384)
                    if not data:
                        break
                    data_buf += data
                    #print(data_buf[0:10])
                    while len(data_buf) >= 2:
                        packet_header = bytes([data_buf[0]])  # Packet header 'D'
                        packet_type = bytes([data_buf[1]])
                        if packet_header != b'D':
                            data_buf = data_buf[1:]
                            #print("if-1: ", len(data_buf))
                            continue

                        if packet_type == b'L':
                            data_buf = data_buf[LOG_PACKET_SIZE:]
                            #print("if-L: ", len(data_buf))
                            continue

                        elif packet_type == b'I':
                            data_buf = data_buf[IMU_PACKET_SIZE:]
                            #print("if-I: ", len(data_buf))
                            continue

                        elif packet_type == b'C':
                            if len(data_buf) < CAMERA_PACKET_HEADER_SIZE:
                                #print("if-3: ", len(data_buf))
                                break
                            header = data_buf[:CAMERA_PACKET_HEADER_SIZE]
                            payload_size = struct.unpack('<2s s x I I', header)[2]

                            total_packet_size = CAMERA_PACKET_HEADER_SIZE + payload_size
                            if len(data_buf) < total_packet_size:
                                #print("if-4: ", len(data_buf), ",", payload_size)
                                break

                            camera_packet = data_buf[:total_packet_size]
                            data_buf = data_buf[total_packet_size:]
                            image = self.parse_camera_packet(camera_packet, conn_name)
                            if image:
                                #image.save(f"{num}.jpg"))
                                #print("image:", conn_name)
                                # print(addr[0],":",addr_name[addr[0]])
                                if client_name_addr.__contains__(addr_name[addr[0]]):
                                    #print("MATCHED")
                                    # length = len(image)
                                    #print(client_name_addr[addr_name[addr[0]]])
                                    # streaming_socket.sendto(length.to_bytes(4, 'big'), client_name_addr[addr_name[addr[0]]])
                                    # streaming_socket.sendto(image, client_name_addr[addr_name[addr[0]]])
                                    self.send_image_via_udp(image, client_name_addr[addr_name[addr[0]]], streaming_socket)
                        else:
                            print(f"RCV: Unknown packet type or invalid data: {packet_type}")
                            data_buf = data_buf[1:]
                            continue

                except socket.timeout:
                    print(f"Connection timeout from {addr}")
                    #self.disconnect_signal.emit(addr)
                    break
                except Exception as e:
                    print(f"Error with client {addr}: {e}")
                    #self.disconnect_signal.emit(addr)
                    break

            conn.close()

    def start_server(self):
        os.makedirs(TIMESTAMP, exist_ok=True)
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as server_socket:
            try:
                server_socket.bind((self.host, self.port))
                server_socket.listen()
                print(f"Server listening on {self.host}:{self.port}")
            except Exception as e:
                print(f"Failed to bind: {e}")
                return

            conn_id = 1
            while True:
                conn, addr = server_socket.accept()
                self.client_sockets.append(conn)
                t = threading.Thread(target=self.handle_client, args=(conn, addr, conn_id))
                self.client_threads.append(t)
                t.start()
                # if self.active_connection:
                #     print(f"Connection accepted from {addr}")
                #     try:
                #         print(f"Closing existing connection from {self.active_addr}")
                #         self.active_connection.close()
                #     except:
                #         pass
                #     if self.client_thread and self.client_thread.is_alive():
                #         self.client_thread.join(timeout=5)

                # self.active_connection = conn
                # self.active_addr = addr
                # self.connection_signal.emit(conn, addr)

                # self.client_thread = Thread(target=self.handle_client, args=(conn, addr, conn_id), name=str(conn_id))
                # self.client_thread.start()

                print(f"Connection-{conn_id} started: {addr}")
                conn_id += 1

def broadcast_ip():
    global addr_name
    global image_dict
    print("start broadcast")
    REPLY_MSG = b"i_am_server"
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind(("", UDP_PORT))
    while True:
        data, addr = sock.recvfrom(1024)
        data = str(data).split('\'')[1]
        print(data)
        data = data.split(':')
        name = data[0]
        command = data[1]
        if command == "who_is_server":
            print(f"Discovery from {addr}")
            sock.sendto(REPLY_MSG, addr)
            image_dict[name] = []
            addr_name[addr[0]] = name
            print(addr[0])
            print(name)

def stream_images():
    global client_name_addr
    global streaming_socket
    print("start image stream")
    streaming_socket.bind(("", STREAM_PORT))
    while True:
        data, addr = streaming_socket.recvfrom(1024)
        data = str(data).split('\'')[1]
        print(data)
        data = data.split(':')
        client_name = data[0]
        command = data[1]
        if command == "require video streaming":
            print(f"Discovery VR Client from {addr}")
            client_name_addr[client_name] = addr
        if command == "disconnect":
            print(f"VR Client {addr} disconnected")
            client_name_addr.pop(client_name)


if __name__ == "__main__":
    HOST_IP = get_local_ip()
    t1 = threading.Thread(target=broadcast_ip)
    # REPLY_MSG = b"i_am_server"
    # sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    # sock.bind(("", UDP_PORT))
    # while True:
    #     data, addr = sock.recvfrom(1024)
    #     if data == DISCOVERY_MSG:
    #         print(f"Discovery from {addr}")
    #         sock.sendto(REPLY_MSG, addr)
    server = CameraServer(HOST_IP, HOST_PORT)
    t2 = threading.Thread(target=server.start_server)
    t3 = threading.Thread(target=stream_images)
    t1.start()
    t2.start()
    t3.start()
    # server.start_server()
