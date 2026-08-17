import os


local_mysql_host = os.getenv("MYSQL_HOST", "127.0.0.1")
local_mysql_port = int(os.getenv("MYSQL_PORT", "3306"))
local_mysql_user = os.getenv("MYSQL_USER", "sca")
local_mysql_password = os.getenv("MYSQL_PASSWORD", "sca123")
local_mysql_db = os.getenv("MYSQL_DATABASE", "sca")
