"""Gunicorn 配置"""
bind = "0.0.0.0:8787"
workers = 2
timeout = 120
worker_class = "gthread"
threads = 4
keepalive = 5
max_requests = 1000
max_requests_jitter = 50
preload_app = True
