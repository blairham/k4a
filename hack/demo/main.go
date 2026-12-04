// SPDX-FileCopyrightText: 2026 Blair Hamilton
// SPDX-License-Identifier: Apache-2.0

// Command demo runs a seeded, in-process fake Kafka cluster for the README
// screenshots (make screenshots). It is three kfake brokers with a handful of
// topics, live consumer groups, a lagging one, ACLs and client quotas, and it
// keeps producing so the Messages view has something to tail. Nothing here
// touches a real cluster; the data is made up and the cluster lives only as
// long as the process.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"math/rand/v2"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
)

type topic struct {
	configs    map[string]*string
	gen        func(r *rand.Rand, i int) (key string, value any)
	name       string
	seed       int
	partitions int32
}

const (
	topicOrders  = "orders"
	cfgRetention = "retention.ms"
	fieldStatus  = "status"
	methodCard   = "card"
)

func ptr(s string) *string { return &s }

var (
	customers = []string{"cus_7Hq2", "cus_9Lm4", "cus_3Kd8", "cus_1Pz6", "cus_5Wr0", "cus_2Nx9", "cus_8Bt3", "cus_4Vc7"}
	skus      = []string{"SKU-1042", "SKU-2210", "SKU-3381", "SKU-4096", "SKU-5127", "SKU-6603"}
	regions   = []string{"us-east-1", "us-west-2", "eu-west-1"}
	statuses  = []string{"created", "paid", "packed", "shipped", "delivered"}
	events    = []string{"page_view", "add_to_cart", "checkout_start", "search", "login"}
	pages     = []string{"/", "/search", "/product/SKU-2210", "/cart", "/checkout", "/account"}
)

func pick[T any](r *rand.Rand, s []T) T { return s[r.IntN(len(s))] }

var topics = []topic{
	{
		name: topicOrders, partitions: 6, seed: 2400,
		configs: map[string]*string{cfgRetention: ptr("604800000")},
		gen: func(r *rand.Rand, i int) (string, any) {
			id := fmt.Sprintf("ord_%06d", 100000+i)
			n := 1 + r.IntN(3)
			items := make([]map[string]any, n)
			total := 0.0
			for j := range items {
				price := float64(500+r.IntN(9500)) / 100
				qty := 1 + r.IntN(4)
				total += price * float64(qty)
				items[j] = map[string]any{"sku": pick(r, skus), "qty": qty, "price": price}
			}
			return id, map[string]any{
				"order_id": id, "customer_id": pick(r, customers), fieldStatus: pick(r, statuses),
				"region": pick(r, regions), "currency": "USD", "total": float64(int(total*100)) / 100,
				"items": items,
			}
		},
	},
	{
		name: "payments", partitions: 3, seed: 1800,
		gen: func(r *rand.Rand, i int) (string, any) {
			id := fmt.Sprintf("pay_%06d", 500000+i)
			return id, map[string]any{
				"payment_id": id,
				"order_id":   fmt.Sprintf("ord_%06d", 100000+r.IntN(2400)),
				"method":     pick(r, []string{methodCard, methodCard, methodCard, "paypal", "apple_pay"}),
				"amount": float64(
					1000+r.IntN(40000),
				) / 100,
				fieldStatus: pick(r, []string{"authorized", "captured", "captured", "refunded"}),
			}
		},
	},
	{
		name: "inventory", partitions: 3, seed: 600,
		configs: map[string]*string{"cleanup.policy": ptr("compact")},
		gen: func(r *rand.Rand, _ int) (string, any) {
			sku := pick(r, skus)
			return sku, map[string]any{
				"sku":       sku,
				"warehouse": pick(r, []string{"SEA-1", "IAD-2", "DUB-1"}),
				"on_hand":   r.IntN(900),
				"reserved":  r.IntN(40),
			}
		},
	},
	{
		name: "user-events", partitions: 12, seed: 6000,
		configs: map[string]*string{cfgRetention: ptr("86400000")},
		gen: func(r *rand.Rand, _ int) (string, any) {
			c := pick(r, customers)
			return c, map[string]any{
				"customer_id": c,
				"event":       pick(r, events),
				"page":        pick(r, pages),
				"session":     fmt.Sprintf("s_%x", r.Uint32()),
			}
		},
	},
	{
		name: "shipments", partitions: 3, seed: 900,
		gen: func(r *rand.Rand, i int) (string, any) {
			id := fmt.Sprintf("shp_%06d", 700000+i)
			return id, map[string]any{
				"shipment_id": id,
				"carrier":     pick(r, []string{"UPS", "FedEx", "USPS", "DHL"}),
				fieldStatus:   pick(r, []string{"label_created", "in_transit", "out_for_delivery", "delivered"}),
			}
		},
	},
	{
		name: "audit-log", partitions: 1, seed: 300,
		configs: map[string]*string{cfgRetention: ptr("-1")},
		gen: func(r *rand.Rand, _ int) (string, any) {
			return "", map[string]any{
				"actor":  pick(r, []string{"alice", "bob", "deploy-bot"}),
				"action": pick(r, []string{"topic.create", "acl.update", "config.alter", "group.reset"}),
			}
		},
	},
}

func main() {
	port := flag.Int("port", 19092, "first broker port; the cluster takes three in a row")
	flag.Parse()

	fake, err := kfake.NewCluster(
		kfake.NumBrokers(3),
		kfake.Ports(*port, *port+1, *port+2),
		kfake.ClusterID("k4a-demo"),
	)
	if err != nil {
		fail(err)
	}
	defer fake.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	cl, err := kgo.NewClient(kgo.SeedBrokers(fake.ListenAddrs()...), kgo.ProducerLinger(5*time.Millisecond))
	if err != nil {
		fail(err)
	}
	defer cl.Close()
	adm := kadm.NewClient(cl)

	if err := seed(ctx, cl, adm); err != nil {
		fail(err)
	}

	// Live members, so the Groups view shows Stable groups beside the Empty one.
	for _, g := range []struct {
		name   string
		topics []string
	}{
		{"order-service", []string{topicOrders, "payments"}},
		{"fulfillment", []string{topicOrders, "shipments"}},
		{"analytics", []string{"user-events"}},
	} {
		go consume(ctx, fake.ListenAddrs(), g.name, g.topics)
	}

	fmt.Println("ready", fake.ListenAddrs()[0])

	// Keep producing so the Messages tail moves.
	r := rand.New(rand.NewPCG(2, 2))
	n := 0
	tick := time.NewTicker(150 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		for _, t := range topics[:4] {
			cl.Produce(ctx, record(r, t, t.seed+n), nil)
		}
		n++
	}
}

func seed(ctx context.Context, cl *kgo.Client, adm *kadm.Client) error {
	for _, t := range topics {
		if _, err := adm.CreateTopic(ctx, t.partitions, 3, t.configs, t.name); err != nil {
			return fmt.Errorf("create %s: %w", t.name, err)
		}
	}

	r := rand.New(rand.NewPCG(1, 1))
	start := time.Now().Add(-6 * time.Hour)
	for _, t := range topics {
		for i := range t.seed {
			rec := record(r, t, i)
			rec.Timestamp = start.Add(time.Duration(i) * 6 * time.Hour / time.Duration(t.seed))
			cl.Produce(ctx, rec, nil)
		}
	}
	if err := cl.Flush(ctx); err != nil {
		return err
	}

	// billing has no members and has fallen behind: committed offsets about
	// two thirds of the way into payments.
	ends, err := adm.ListEndOffsets(ctx, "payments")
	if err != nil {
		return err
	}
	offs := make(kadm.Offsets)
	ends.Each(func(o kadm.ListedOffset) {
		offs.AddOffset(o.Topic, o.Partition, o.Offset*2/3, -1)
	})
	if _, err = adm.CommitOffsets(ctx, "billing", offs); err != nil {
		return err
	}

	acls := []*kadm.ACLBuilder{
		kadm.NewACLs().
			Allow("User:order-service").
			Topics(topicOrders, "payments").
			Operations(kadm.OpRead, kadm.OpDescribe).
			Groups("order-service"),
		kadm.NewACLs().Allow("User:order-service").Topics(topicOrders).Operations(kadm.OpWrite),
		kadm.NewACLs().Allow("User:analytics").Topics("user-events").Operations(kadm.OpRead).Groups("analytics"),
		kadm.NewACLs().Allow("User:fulfillment").Topics("shipments").Operations(kadm.OpAll),
		kadm.NewACLs().Deny("User:*").Topics("audit-log").Operations(kadm.OpWrite),
	}
	for _, b := range acls {
		b.ResourcePatternType(kadm.ACLPatternLiteral)
		if _, err = adm.CreateACLs(ctx, b); err != nil {
			return fmt.Errorf("create ACLs: %w", err)
		}
	}

	_, err = adm.AlterClientQuotas(ctx, []kadm.AlterClientQuotaEntry{
		{
			Entity: kadm.ClientQuotaEntity{{Type: "user", Name: ptr("analytics")}},
			Ops:    []kadm.AlterClientQuotaOp{{Key: "consumer_byte_rate", Value: 4194304}},
		},
		{
			Entity: kadm.ClientQuotaEntity{{Type: "client-id", Name: ptr("billing")}},
			Ops: []kadm.AlterClientQuotaOp{
				{Key: "producer_byte_rate", Value: 1048576},
				{Key: "request_percentage", Value: 25},
			},
		},
	})
	return err
}

func record(r *rand.Rand, t topic, i int) *kgo.Record {
	key, value := t.gen(r, i)
	b, err := json.Marshal(value)
	if err != nil {
		fail(err)
	}
	rec := &kgo.Record{Topic: t.name, Value: b}
	if key != "" {
		rec.Key = []byte(key)
	}
	rec.Headers = []kgo.RecordHeader{{Key: "content-type", Value: []byte("application/json")}}
	return rec
}

func consume(ctx context.Context, seeds []string, group string, ts []string) {
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(seeds...),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(ts...),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.ClientID(group),
	)
	if err != nil {
		fail(err)
	}
	defer cl.Close()
	// Slower than the producer, so the groups show a little lag.
	for ctx.Err() == nil {
		cl.PollRecords(ctx, 20)
		time.Sleep(200 * time.Millisecond)
	}
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, "demo:", err)
	os.Exit(1)
}
