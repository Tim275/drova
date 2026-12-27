// Package pgtest serves a Postgres whose reads break halfway.
package pgtest

import (
	"context"
	"net"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/jackc/pgx/v5/pgxpool"
)

// BrokenRead returns a pool where every SELECT sends the given text columns as
// one row and then fails.
func BrokenRead(t *testing.T, row ...string) *pgxpool.Pool {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go serve(conn, row)
		}
	}()

	pool, err := pgxpool.New(context.Background(),
		"postgres://u@"+ln.Addr().String()+"/db?sslmode=disable&default_query_exec_mode=simple_protocol")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}

func serve(conn net.Conn, row []string) {
	defer func() { _ = conn.Close() }()
	be := pgproto3.NewBackend(conn, conn)
	if _, err := be.ReceiveStartupMessage(); err != nil {
		return
	}
	be.Send(&pgproto3.AuthenticationOk{})
	be.Send(&pgproto3.ParameterStatus{Name: "standard_conforming_strings", Value: "on"})
	be.Send(&pgproto3.ParameterStatus{Name: "client_encoding", Value: "UTF8"})
	be.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})

	for be.Flush() == nil {
		msg, err := be.Receive()
		if err != nil {
			return
		}
		q, ok := msg.(*pgproto3.Query)
		if !ok {
			return
		}
		status := byte('T')
		if strings.HasPrefix(strings.TrimSpace(q.String), "SELECT") {
			desc, data := &pgproto3.RowDescription{}, &pgproto3.DataRow{}
			for _, v := range row {
				// OID 0 lets pgx parse the text by the type of the scan target
				desc.Fields = append(desc.Fields, pgproto3.FieldDescription{Name: []byte("c"), DataTypeSize: -1, TypeModifier: -1})
				data.Values = append(data.Values, []byte(v))
			}
			be.Send(desc)
			be.Send(data)
			be.Send(&pgproto3.ErrorResponse{Severity: "ERROR", Code: "57014", Message: "canceling statement"})
			status = 'E'
		} else {
			be.Send(&pgproto3.CommandComplete{CommandTag: []byte(q.String)})
		}
		be.Send(&pgproto3.ReadyForQuery{TxStatus: status})
	}
}
