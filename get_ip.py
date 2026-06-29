import urllib.request

print("正在查询真实国内 IP...")
# 使用国内的 ipip.net 接口，并伪装成普通浏览器
req = urllib.request.Request(
    'https://myip.ipip.net',
    headers={'User-Agent': 'Mozilla/5.0'}
)
result = urllib.request.urlopen(req).read().decode('utf8')
print("✅", result)