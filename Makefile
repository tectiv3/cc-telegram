.PHONY: build format lint check

build:
	go build -o cc-telegram .

format:
	gofmt -w .

lint:
	go vet ./...

check: format lint build
