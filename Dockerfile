FROM scratch
WORKDIR /root/
COPY iot-service /iot-service
EXPOSE 8080
ENTRYPOINT ["/iot-service"]