package ledgerd_test

import (
	"context"
	"fmt"
	"log"

	ledgerd "github.com/laiwf94/ledgerd/client/go"
)

func Example() {
	ctx := context.Background()
	c, err := ledgerd.New("http://localhost:8080", ledgerd.WithToken("my-api-key"), ledgerd.WithReadYourWrites())
	if err != nil {
		log.Fatal(err)
	}
	if _, err := c.CreateAccount(ctx, ledgerd.AccountRequest{ID: "cash", Currency: "USD", NormalBalance: ledgerd.Debit}); err != nil && !ledgerd.IsCode(err, ledgerd.CodeAlreadyExists) {
		log.Fatal(err)
	}
	// Retried safely: every attempt carries the same Idempotency-Key.
	t, err := c.CreateTransfer(ctx, ledgerd.Move("USD", "cash", "alice", 5000), ledgerd.WithIdempotencyKey("order-1042"))
	switch {
	case ledgerd.IsCode(err, ledgerd.CodeLimitExceeded):
		fmt.Println("refused: not enough money")
	case err != nil:
		log.Fatal(err)
	default:
		fmt.Println(t.ID, t.State)
	}
}
