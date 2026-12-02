// Command kvclient is a small CLI for the store's gRPC API.
//
//	kvclient -addr 127.0.0.1:9090 put greeting hello
//	kvclient -addr 127.0.0.1:9090 put session abc123 -ttl 60
//	kvclient -addr 127.0.0.1:9090 get greeting
//	kvclient -addr 127.0.0.1:9090 delete greeting
//	kvclient -addr 127.0.0.1:9090 status
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/pranith27/distributed-kv-store/api/kvpb"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:9090", "gRPC address of any cluster node")
	flag.Parse()

	args := flag.Args()
	if len(args) < 1 {
		usage()
	}

	conn, err := grpc.NewClient(*addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("kvclient: dial %s: %v", *addr, err)
	}
	defer conn.Close()
	client := kvpb.NewKVStoreClient(conn)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	switch args[0] {
	case "put":
		if len(args) < 3 {
			usage()
		}
		fs := flag.NewFlagSet("put", flag.ExitOnError)
		ttl := fs.Int64("ttl", 0, "time to live in seconds (0 = no expiry)")
		// Flags may appear after the positional args: put KEY VALUE -ttl 60.
		_ = fs.Parse(args[3:])
		resp, err := client.Put(ctx, &kvpb.PutRequest{
			Key:        args[1],
			Value:      []byte(args[2]),
			TtlSeconds: *ttl,
		})
		if err != nil {
			log.Fatalf("kvclient: put: %v", err)
		}
		fmt.Printf("stored=%v\n", resp.GetStored())
	case "get":
		if len(args) < 2 {
			usage()
		}
		resp, err := client.Get(ctx, &kvpb.GetRequest{Key: args[1]})
		if err != nil {
			log.Fatalf("kvclient: get: %v", err)
		}
		if !resp.GetFound() {
			fmt.Println("(not found)")
			os.Exit(1)
		}
		fmt.Println(string(resp.GetValue()))
	case "delete":
		if len(args) < 2 {
			usage()
		}
		resp, err := client.Delete(ctx, &kvpb.DeleteRequest{Key: args[1]})
		if err != nil {
			log.Fatalf("kvclient: delete: %v", err)
		}
		fmt.Printf("deleted=%v\n", resp.GetDeleted())
	case "status":
		resp, err := client.ClusterStatus(ctx, &kvpb.ClusterStatusRequest{})
		if err != nil {
			log.Fatalf("kvclient: status: %v", err)
		}
		fmt.Printf("state=%s leader=%s\n", resp.GetState(), resp.GetLeaderId())
		for _, p := range resp.GetPeers() {
			role := "follower"
			if p.GetIsLeader() {
				role = "leader"
			}
			fmt.Printf("  %-10s %-8s raft=%s http=%s grpc=%s\n",
				p.GetId(), role, p.GetRaftAddr(), p.GetHttpAddr(), p.GetGrpcAddr())
		}
	default:
		usage()
	}
}

func usage() {
	fmt.Fprintf(os.Stderr, "usage: kvclient -addr HOST:PORT <put KEY VALUE [-ttl SECONDS] | get KEY | delete KEY | status>\n")
	os.Exit(2)
}
