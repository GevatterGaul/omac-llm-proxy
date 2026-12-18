.PHONY: all test clean
all:
	cd .. && go build -trimpath -o scripts/omac-llm-proxy .
test:
	cd .. && go test ./... && python3 -m unittest discover -s tests -v
clean:
	$(RM) omac-llm-proxy
