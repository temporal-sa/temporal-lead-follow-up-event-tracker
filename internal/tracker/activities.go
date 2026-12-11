package tracker

import (
	"context"
	"errors"

	"go.temporal.io/sdk/temporal"
)

type Activities struct {
	Store Store
}

type SlugWrite struct {
	State EventState `json:"state"`
	Slug  string     `json:"slug"`
}

type LookupInput struct {
	EventID   string `json:"eventId"`
	Email     string `json:"email"`
	RequestID string `json:"requestId"`
}

type SubmissionWrite struct {
	State   EventState `json:"state"`
	Lead    Lead       `json:"lead"`
	Receipt Receipt    `json:"receipt"`
}

// storeError turns the store's definite answers into errors a retry can't change.
func storeError(err error) error {
	switch {
	case errors.Is(err, ErrTaken):
		return temporal.NewNonRetryableApplicationError(err.Error(), "Taken", nil)
	case errors.Is(err, ErrFenced):
		return temporal.NewNonRetryableApplicationError(err.Error(), "Fenced", nil)
	case errors.Is(err, ErrNotStored):
		return temporal.NewNonRetryableApplicationError(err.Error(), "Missing", nil)
	}
	return err
}

func (a *Activities) CreateEvent(ctx context.Context, state EventState) error {
	return storeError(a.Store.Create(ctx, state))
}

func (a *Activities) ClaimEvent(ctx context.Context, id string) (EventState, error) {
	state, err := a.Store.Claim(ctx, id)
	return state, storeError(err)
}

func (a *Activities) SaveEvent(ctx context.Context, state EventState) error {
	return storeError(a.Store.SaveEvent(ctx, state))
}

func (a *Activities) SaveSlug(ctx context.Context, write SlugWrite) error {
	return storeError(a.Store.SaveSlug(ctx, write.State, write.Slug))
}

func (a *Activities) Lookup(ctx context.Context, input LookupInput) (Existing, error) {
	return a.Store.Lookup(ctx, input.EventID, input.Email, input.RequestID)
}

func (a *Activities) SaveSubmission(ctx context.Context, write SubmissionWrite) error {
	return storeError(a.Store.SaveSubmission(ctx, write.State, write.Lead, write.Receipt))
}
