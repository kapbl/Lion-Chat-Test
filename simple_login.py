import requests
import json
import threading
import time
import websocket
import random
from concurrent.futures import ThreadPoolExecutor, as_completed
from  message_pb2 import Message

# 登录接口URL
LOGIN_URL = "http://localhost/v1/api/user/login"
# WebSocket连接URL
WEBSOCKET_URL = "ws://localhost/v1/api/webSocket/connect"

# 成功和失败计数器
success_count = 0
fail_count = 0
ws_success_count = 0
ws_fail_count = 0
lock = threading.Lock()

def generate_users():
    """生成1000个用户的登录信息"""
    users = []
    for i in range(1, 3001):
        users.append({
            "username": f"user_{i:04d}",
            "password": f"password_{i:04d}"
        })
    return users

def connect_websocket(uuid, token=None):
    """建立WebSocket连接并保持连接"""
    global ws_success_count, ws_fail_count
    
    def keep_connection_alive(ws, uuid):
        """保持连接活跃的心跳函数"""
        try:
            while ws.connected:
                # 每30秒发送一次心跳消息
                time.sleep(30)
                if ws.connected:
                    # 创建心跳消息
                    heartbeat_message = Message(
                        to=uuid,
                        content="heartbeat",
                        contentType=1,
                        type="ping",
                        messageType=1
                    )
                    ws.send(heartbeat_message.SerializeToString())
                    print(f"💓 用户 {uuid} 发送心跳")
        except Exception as e:
            print(f"💔 用户 {uuid} 心跳异常: {str(e)}")
    
    try:
        # 构造WebSocket URL，如果有token则添加到URL参数中
        ws_url = WEBSOCKET_URL
        if token:
            ws_url += f"?token={token}"
        
        # 创建WebSocket连接
        ws = websocket.create_connection(ws_url, timeout=10)
       
        if ws.connected:
            with lock:
                ws_success_count += 1
            print(f"🔗 用户 {uuid} WebSocket连接成功 (第{ws_success_count}个) - 保持连接")
            
            # 发送初始消息
            message = Message(
                to=uuid,
                content="connected",
                contentType=1,
                type="ping",
                messageType=1
            )
            
            # 序列化为protobuf二进制格式
            test_message = message.SerializeToString()
            ws.send(test_message)
            
            # 接收响应（可选）
            try:
                response = ws.recv()
                print(f"  收到响应: {response[:50]}...")
            except:
                pass
            
            # 启动心跳线程保持连接
            heartbeat_thread = threading.Thread(
                target=keep_connection_alive, 
                args=(ws, uuid),
                daemon=True
            )
            heartbeat_thread.start()
            
            # 返回WebSocket对象以便外部管理
            return ws
            
        else:
            with lock:
                ws_fail_count += 1
            print(f"✗ 用户 {uuid} WebSocket连接失败")
            return None
        
    except Exception as e:
        with lock:
            ws_fail_count += 1
        print(f"✗ 用户 {uuid} WebSocket连接失败: {str(e)}")
        return None

def login_user(user_data):
    """登录单个用户并建立WebSocket连接"""
    global success_count, fail_count
    
    username = user_data["username"]
    password = user_data["password"]
    
    # 构造登录数据
    login_data = {
        "username": username,
        "password": password
    }
    
    token = None
    
    try:
        # 发送登录请求
        response = requests.post(
            LOGIN_URL,
            json=login_data,
            headers={"Content-Type": "application/json"},
            timeout=10
        )
        
        if response.status_code == 200:
            with lock:
                success_count += 1
            print(f"✓ 用户 {username} 登录成功 (第{success_count}个)")
            # 尝试解析响应获取token
            try:
                result = response.json()
                if 'token' in result:
                    token = result['token']
                    print(f"  Token: {token[:30]}...")
                if 'data' in result:
                    uuid = result['data']['userinfo']['uuid']
                    token = result['data']['token']
                    print(f"  uuid: {uuid}")
            except:
                print(f"  响应: {response.text[:50]}...")
            
            # 登录成功后建立WebSocket连接
            if token or True:  # 即使没有token也尝试连接
                ws_connection = connect_websocket(uuid, token)
                if ws_connection:
                    # 将连接信息返回以便主函数管理
                    return {"username": username, "uuid": uuid, "ws": ws_connection, "token": token}
                
        else:
            with lock:
                fail_count += 1
            print(f"✗ 用户 {username} 登录失败: {response.status_code}")
            print(f"  错误信息: {response.text[:100]}")
                
    except requests.exceptions.ConnectionError:
        with lock:
            fail_count += 1
            print(f"✗ 用户 {username} 登录失败: 无法连接到服务器")
    except requests.exceptions.Timeout:
        with lock:
            fail_count += 1
            print(f"✗ 用户 {username} 登录失败: 请求超时")
    except requests.exceptions.RequestException as e:
        with lock:
            fail_count += 1
            print(f"✗ 用户 {username} 登录失败: {str(e)}")
    
    return username

def send_random_messages(active_connections):
    """随机发送消息的函数"""
    while True:
        try:
            # 等待随机时间（2-8秒）
            #wait_time = random.randint(1, 2)
            time.sleep(0.3)
            
            # 检查是否有足够的活跃连接
            available_connections = [conn for conn in active_connections if conn['ws'].connected]
            
            if len(available_connections) >= 2:
                # 随机选择发送者和接收者
                sender = random.choice(available_connections)
                receiver = random.choice([conn for conn in available_connections if conn['uuid'] != sender['uuid']])
                
                # 创建消息
                message = Message(
                    fromUsername=sender['username'],
                    to=receiver['uuid'],
                    content=random.choice(["你好", "你好吗", "你好啊", "你好吗？", "你好啊？"]),
                    contentType=1,
                    type="message",
                    messageType=1,
                    messageId=f"{sender['uuid']}_{int(time.time())}",
                    timestamp=int(time.time()),
                    **{"from": sender['uuid']},  # 使用字典解包避免Python关键字冲突
                )
                
                # 发送消息
                try:
                    sender['ws'].send(message.SerializeToString())
                    print(f"💬 {sender['username']} -> {receiver['username']}: 你好")
                except Exception as e:
                    print(f"❌ 消息发送失败 {sender['username']} -> {receiver['username']}: {str(e)}")
            else:
                print(f"⚠️ 活跃连接不足，无法发送随机消息 (当前: {len(available_connections)})")
                
        except Exception as e:
            print(f"❌ 随机消息发送异常: {str(e)}")
            time.sleep(5)  # 出错时等待5秒再继续

def main():
    """主函数：批量登录1000个用户并保持WebSocket连接"""
    print("开始批量登录1000个客户端...")
    print(f"登录接口: {LOGIN_URL}")
    print("-" * 60)
    
    # 生成用户数据
    print("正在生成用户登录数据...")
    users = generate_users()
    print(f"生成了 {len(users)} 个用户的登录信息")
    print("用户名格式: user_0001 到 user_1000")
    print("密码格式: password_0001 到 password_1000")
    print("-" * 60)
    
    start_time = time.time()
    active_connections = []  # 存储活跃的WebSocket连接
    
    # 使用线程池并发登录，限制并发数避免服务器压力过大
    with ThreadPoolExecutor(max_workers=20) as executor:
        # 提交所有登录任务
        futures = [executor.submit(login_user, user) for user in users]
        
        # 等待所有任务完成并收集连接
        for future in as_completed(futures):
            try:
                result = future.result()
                if result and isinstance(result, dict) and 'ws' in result:
                    active_connections.append(result)
                    print(f"📊 当前活跃连接数: {len(active_connections)}")
            except Exception as e:
                print(f"任务执行异常: {e}")
    
    end_time = time.time()
    
    print("-" * 60)
    print(f"批量登录和WebSocket连接完成！")
    print(f"总用户数: {len(users)}")
    print(f"登录成功: {success_count}")
    print(f"登录失败: {fail_count}")
    print(f"WebSocket连接成功: {ws_success_count}")
    print(f"WebSocket连接失败: {ws_fail_count}")
    print(f"活跃WebSocket连接数: {len(active_connections)}")
    print(f"总耗时: {end_time - start_time:.2f} 秒")
    print(f"登录成功率: {(success_count/len(users))*100:.1f}%")
    print(f"WebSocket连接成功率: {(ws_success_count/len(users))*100:.1f}%")
    
    if success_count > 0:
        print(f"平均每次操作耗时: {(end_time - start_time)/len(users):.3f} 秒")
    
    # 保持连接活跃
    if active_connections:
        print("-" * 60)
        print(f"🔄 保持 {len(active_connections)} 个WebSocket连接活跃...")
        print("🎲 启动随机消息发送功能...")
        print("按 Ctrl+C 退出程序")
        
        # 启动随机消息发送线程
        message_thread = threading.Thread(
            target=send_random_messages,
            args=(active_connections,),
            daemon=True
        )
        message_thread.start()
        
        try:
            while True:
                # 检查连接状态
                active_count = sum(1 for conn in active_connections if conn['ws'].connected)
                print(f"⏰ {time.strftime('%H:%M:%S')} - 活跃连接: {active_count}/{len(active_connections)}")
                time.sleep(60)  # 每分钟检查一次
        except KeyboardInterrupt:
            print("\n🛑 正在关闭所有WebSocket连接...")
            for conn in active_connections:
                try:
                    if conn['ws'].connected:
                        conn['ws'].close()
                        print(f"✓ 已关闭用户 {conn['username']} 的连接")
                except:
                    pass
            print("所有连接已关闭，程序退出。")
    else:
        print("没有活跃的WebSocket连接。")

if __name__ == "__main__":
    main()