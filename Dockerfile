FROM golang:1.25-alpine AS build
WORKDIR /app
COPY go.mod ./
COPY . .

RUN go build -o /main ./server
FROM alpine:latest
WORKDIR /root/
COPY --from=build /main .

# Expose port 8080
EXPOSE 8080

# Run the binary
CMD ["./main"]
