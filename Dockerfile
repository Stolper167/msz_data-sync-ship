FROM bellsoft/liberica-openjdk-debian:17.0.11-cds
# 创建工作目录
WORKDIR /app

COPY target/*.jar app.jar

# 容器启动命令
ENTRYPOINT ["java", "-jar", "/app/app.jar"]