import requests
import json
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed

# 注册接口URL
REGISTER_URL = "http://localhost/v1/api/user/register"

# 成功和失败计数器
success_count = 0
fail_count = 0
lock = threading.Lock()

def register_user(user_id):
    """注册单个用户"""
    global success_count, fail_count
    
    # 构造注册数据
    register_data = {
        "username": f"user_{user_id:04d}",
        "nickname": f"用户_{user_id:04d}",
        "password": f"password_{user_id:04d}"
    }
    
    try:
        # 发送注册请求
        response = requests.post(
            REGISTER_URL,
            json=register_data,
            headers={"Content-Type": "application/json"},
            timeout=10
        )
        
        with lock:
            if response.status_code == 200:
                success_count += 1
                print(f"✓ 用户 {register_data['username']} 注册成功 (第{success_count}个)")
            else:
                fail_count += 1
                print(f"✗ 用户 {register_data['username']} 注册失败: {response.status_code} - {response.text}")
                
    except requests.exceptions.RequestException as e:
        with lock:
            fail_count += 1
            print(f"✗ 用户 {register_data['username']} 注册失败: {str(e)}")
    
    return user_id

def main():
    """主函数：批量注册10000个用户"""
    print("开始批量注册10000个用户...")
    print(f"注册接口: {REGISTER_URL}")
    print("-" * 50)
    
    start_time = time.time()
    
    # 使用线程池并发注册，限制并发数避免服务器压力过大
    with ThreadPoolExecutor(max_workers=20) as executor:
        # 提交所有注册任务
        futures = [executor.submit(register_user, i) for i in range(1, 10001)]
        
        # 等待所有任务完成
        for future in as_completed(futures):
            try:
                future.result()
            except Exception as e:
                print(f"任务执行异常: {e}")
    
    end_time = time.time()
    
    print("-" * 50)
    print(f"批量注册完成！")
    print(f"总用户数: 10000")
    print(f"成功注册: {success_count}")
    print(f"注册失败: {fail_count}")
    print(f"总耗时: {end_time - start_time:.2f} 秒")
    print(f"成功率: {(success_count/1000)*100:.1f}%")

if __name__ == "__main__":
    main()