module github.com/GetStream/PiccoloRTC/examples/showcase/sfu

go 1.27.4

require (
	github.com/GetStream/PiccoloRTC/go v0.0.0
	github.com/GetStream/protocol v1.50.1-0.20261222185301-d0ed70f4342a
	github.com/gobwas/ws v1.4.0
	github.com/pion/rtcp v1.2.20
	github.com/quic-go/quic-go v0.67.0
	github.com/thesyncim/gopus v0.2.11
	google.golang.org/protobuf v1.36.10
)

require (
	github.com/gobwas/httphead v0.1.0 // indirect
	github.com/gobwas/pool v0.2.1 // indirect
	golang.org/x/crypto v0.60.0 // indirect
	golang.org/x/net v0.64.0 // indirect
	golang.org/x/sys v0.50.0 // indirect
)

replace github.com/GetStream/PiccoloRTC/go => ../../../go
