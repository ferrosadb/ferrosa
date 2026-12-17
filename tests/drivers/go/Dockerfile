FROM mirror.gcr.io/library/golang:1.22-alpine@sha256:1699c10032ca2582ec89a24a1312d986a3f094aed3d5c1147b19880afe40e052

WORKDIR /tests
COPY go.mod go.sum ./
RUN go mod download

COPY main_test.go ./

CMD ["go", "test", "-v", "-count=1", "./..."]
