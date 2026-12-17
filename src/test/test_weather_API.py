import requests

def test_weather_api(api_key):
    url = f"https://api.openweathermap.org/data/2.5/weather?q=New+York&appid={api_key}&units=metric"
    response = requests.get(url)
    
    if response.status_code == 200:
        data = response.json()
        print(f"✅ API 连接成功！")
        print(f"纽约当前天气: {data['weather'][0]['description']}")
        print(f"当前温度: {data['main']['temp']}°C")
    else:
        print(f"❌ 出错了！错误代码: {response.status_code}")
        print(f"错误信息: {response.text}")

# 替换成你的 Key
MY_KEY = "48ba85ae339ce64db3099f9d4f90a9c9"
test_weather_api(MY_KEY)