.PHONY: build setup test vet lint fmt

build:
	./mvnw -q -B -DskipTests package

test:
	./mvnw -q -B verify
