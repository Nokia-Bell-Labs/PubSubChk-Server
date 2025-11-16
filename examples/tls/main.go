// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: 2022 mochi-mqtt, mochi-co
// SPDX-FileContributor: mochi-co

package main

import (
	"crypto/tls"
	"log"
	"os"
	"os/signal"
	"syscall"

	mqtt "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/hooks/auth"
	"github.com/mochi-mqtt/server/v2/listeners"
)

var (
	testCertificate = []byte(`-----BEGIN CERTIFICATE-----
MIIC9DCCAdygAwIBAgIQIAAdOdk2nkLWyTo4b3iG+jANBgkqhkiG9w0BAQsFADAS
MRAwDgYDVQQKEwdBY21lIENvMB4XDTI1MTAyOTExMTE0MFoXDTI2MTAyOTExMTE0
MFowEjEQMA4GA1UEChMHQWNtZSBDbzCCASIwDQYJKoZIhvcNAQEBBQADggEPADCC
AQoCggEBAKifTaLeK/dgnHUsKiiZy4rzM8fjQ24GwLD4ihD4PcaPfA2z0LGHumXT
VW2w02QLJ9nbqHEK6m/nF10Bl/rJEPoxeGKZu2zwPofH/lkGnquhxkpR8t4Gjnot
wuLrCH0b1s9QumiywPrn8/m85lRRZPDZdRTiMYROE/qPg8EQqL3haQn2jolZjOxJ
EQ20XzgCHhW7DiDR/mB1A+X2HdcVk3r0XgAjNY/diswTxyVaBC5NcaFJdRv5Cqch
Lz1SvkSbYTCIKRAbTVvc8dPpNKaFz5qGywX4AoCA2i4JK+WJHcs2DHhWNJjg6W3u
BgfgcuebWYbcaueEHN/xFUmfl7OhYlcCAwEAAaNGMEQwDgYDVR0PAQH/BAQDAgWg
MBMGA1UdJQQMMAoGCCsGAQUFBwMBMAwGA1UdEwEB/wQCMAAwDwYDVR0RBAgwBocE
fwAAATANBgkqhkiG9w0BAQsFAAOCAQEABTJ47L8CM2oujzpQ4BLxD/6RHSSFUIUu
qI0X5JFSjynoxYlWSPPiOSebI+UZxwgHhpi6zmR2S2WWxKiKELOxpib1o+mOSttO
jCkZG9HMrXZfgsUOyQvYZPxuMh8PwkmtrQFUvGZ1sgCMIC4fVgbWUC0JoBT0rbCf
1lxEFN9mqv+AIjXxRVyQrLTHibltz53kZPYFjY7wKJ/tATzOYJEty0IQ0mefR5I6
xbaohjv7vWvJOf4b7fpJgDKdOPuUjqkFlTWGA1OdHMwbcEybFSlhr4NV2Ed2Rku/
658tJ1sGmLz9TnlE3DBvz4xmpGvA9y1M+VeWxvvQY4zs+hmqhA+MNw==
-----END CERTIFICATE-----
`)

	testPrivateKey = []byte(`-----BEGIN PRIVATE KEY-----
MIIEvgIBADANBgkqhkiG9w0BAQEFAASCBKgwggSkAgEAAoIBAQCon02i3iv3YJx1
LCoomcuK8zPH40NuBsCw+IoQ+D3Gj3wNs9Cxh7pl01VtsNNkCyfZ26hxCupv5xdd
AZf6yRD6MXhimbts8D6Hx/5ZBp6rocZKUfLeBo56LcLi6wh9G9bPULpossD65/P5
vOZUUWTw2XUU4jGEThP6j4PBEKi94WkJ9o6JWYzsSRENtF84Ah4Vuw4g0f5gdQPl
9h3XFZN69F4AIzWP3YrME8clWgQuTXGhSXUb+QqnIS89Ur5Em2EwiCkQG01b3PHT
6TSmhc+ahssF+AKAgNouCSvliR3LNgx4VjSY4Olt7gYH4HLnm1mG3GrnhBzf8RVJ
n5ezoWJXAgMBAAECggEAMqdAJCfHX1WHSm+M7otcqI3sRSSQ8fFXWxIeL4DS1d3u
bxNQIrRaGxKD/CJ9LfVn8Dra+7JCwIDT9N1wsSZLUk0gE8aIle4JarJ6RnYFnhtH
vLWnVmjzzeIHRDFEaIi/W6GtjZv8+qJJGQFU04lr4CoC0NYt98eYmtEXzBxcBEXA
X1WCMYprUFmo62lf6GrNOC/9jMZY+CWCLagUIlwbBoyf0uJk4mLGEZJp/WKqeNkM
rMUbayz18yi8CHH2WILEVQR2d6p60rrppDSg64mZ7p7x6CkKPPWcSn9/KgtMW0Go
GHpDL18Y2AZsN9Y2vhydQutSyfeG/hoOv1mPZBYfgQKBgQDHPhzeFT88gFLsqa7m
err/Su70NzSGZs/PWV0eSukKYAuRMFspEpA+QE9mKMV2ZwWp3hvfxH01L62NHaiv
0fyUNpb5Yr16ksW5l3UqC/BVhXccWLxKoGwqr2a21QMaRoyoCp8yllIgmMoYnBIq
u66qpiOpA8mXtYvDhgVUDpf3FwKBgQDYqC7rnmvVwz3Jt2INbJTzc555r7mPProL
sKcsvfYVusDFOVdPuG7u4+YJobddtfdIJftFNeCzTgoleEHZXHykfHlW8jUuWnx/
x6b8zhIspL0Tw7rjKftP+4XkmgDnl6wyTF6F/MEoQ4K4Rb0paf+mfyLECAe/nwYI
G19L9WD2wQKBgCvWyttCqYtSYOyZ2VX1IzgQ8Mrjarc33/mrnAWSTfxubZ0gmq5K
21oXJGFCD1CiEmjx6gguX65YM0OdhwRIm96wtD9jLnXN3Zuca7c4sUTf/PlLvQJe
ke5CccNA01Hwu/otfCHRWXi6pZ0MmiK08RWzQJ1rq+upknsO/hUksOM5AoGBAKMH
cz8jl5tj7kOytZrKYQ8MqmyA2Y27sr2HMVTOoLVbMSF3c4bujrM+VGRdByECA1CM
HBbJYwsppyLo6gwIt1YCwD+3xGLb/iEc+D/1ROHJGOodd6zmc1CNQQRzCkk67X1v
0BTcy/BjVKMa/yuBsrjzpBKExGfh3uUMy9nZjBxBAoGBAIlVXM9mKTJbkrh/1wOD
hNk39k8zn63vSwmYXcq6fGykPng3CWpSHx0DzIZUYujmVV5Z7AKT/0P2dRENOJWP
I7MbzN7FvqT0E6Ba88gHEiOARJqyjtJSV4fBGVJ+E+8kxXRy+BX07AzS5pGrFmTa
Q6HyRjSmgCO2w/jC56W8X3cQ
-----END PRIVATE KEY-----
`)
)

func main() {
	sigs := make(chan os.Signal, 1)
	done := make(chan bool, 1)
	signal.Notify(sigs, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigs
		done <- true
	}()

	cert, err := tls.X509KeyPair(testCertificate, testPrivateKey)
	if err != nil {
		log.Fatal(err)
	}

	// Basic TLS Config
	tlsConfig := &tls.Config{
		Certificates: []tls.Certificate{cert},
	}

	// Optionally, if you want clients to authenticate only with certs issued by your CA,
	// you might want to use something like this:
	// certPool := x509.NewCertPool()
	// _ = certPool.AppendCertsFromPEM(caCertPem)
	// tlsConfig := &tls.Config{
	//	ClientCAs: certPool,
	// 	ClientAuth: tls.RequireAndVerifyClientCert,
	// }

	server := mqtt.New(nil)
	_ = server.AddHook(new(auth.AllowHook), nil)

	tcp := listeners.NewTCP(listeners.Config{
		ID:        "t1",
		Address:   ":1883",
		TLSConfig: tlsConfig,
	})
	err = server.AddListener(tcp)
	if err != nil {
		log.Fatal(err)
	}

	ws := listeners.NewWebsocket(listeners.Config{
		ID:        "ws1",
		Address:   ":1882",
		TLSConfig: tlsConfig,
	})
	err = server.AddListener(ws)
	if err != nil {
		log.Fatal(err)
	}

	stats := listeners.NewHTTPStats(
		listeners.Config{
			ID:        "stats",
			Address:   ":8080",
			TLSConfig: tlsConfig,
		}, server.Info,
	)
	err = server.AddListener(stats)
	if err != nil {
		log.Fatal(err)
	}

	go func() {
		err := server.Serve()
		if err != nil {
			log.Fatal(err)
		}
	}()

	<-done
	server.Log.Warn("caught signal, stopping...")
	_ = server.Close()
	server.Log.Info("main.go finished")
}
