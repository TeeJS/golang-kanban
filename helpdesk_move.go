package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"mime"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"
)

// Serialize Kanban writes so a second drop sees the first drop's saved status.
var helpdeskMoveMu sync.Mutex

func canMoveHelpdeskTickets(r *http.Request) bool {
	session, _ := r.Context().Value(contextKeyUser).(*SessionData)
	return fsAPIKey != "" && fsDomain != "" && session != nil &&
		session.PasswordAuthenticated && session.Username == getEnv("ADMIN_USER", "admin")
}

func helpdeskStatusColumn(status int) int {
	for i, column := range helpdeskColumns {
		if slices.Contains(column.StatusIDs, status) {
			return i
		}
	}
	return -1
}

func helpdeskStatusHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPatch {
		w.Header().Set("Allow", http.MethodPatch)
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if !canMoveHelpdeskTickets(r) {
		http.Error(w, "Sign in as the Kanban admin to move Helpdesk tickets.", http.StatusForbidden)
		return
	}
	mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/json" {
		http.Error(w, "Expected a JSON status update.", http.StatusUnsupportedMediaType)
		return
	}
	var move struct {
		TicketID   int `json:"ticket_id"`
		FromStatus int `json:"from_status"`
		ToStatus   int `json:"to_status"`
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1024))
	if err != nil || json.Unmarshal(body, &move) != nil || move.TicketID <= 0 {
		http.Error(w, "Invalid Helpdesk move.", http.StatusBadRequest)
		return
	}
	from, to := helpdeskStatusColumn(move.FromStatus), helpdeskStatusColumn(move.ToStatus)
	if from < 0 || to < 0 || helpdeskColumns[to].StatusIDs[0] != move.ToStatus {
		http.Error(w, "Choose a status available on the Helpdesk board.", http.StatusBadRequest)
		return
	}
	if from == to {
		w.WriteHeader(http.StatusNoContent)
		return
	}

	helpdeskMoveMu.Lock()
	defer helpdeskMoveMu.Unlock()
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()

	ticketURL := fmt.Sprintf("https://%s/api/v2/tickets/%d", fsDomain, move.TicketID)
	current, err := requestHelpdeskTicket(ctx, http.MethodGet, ticketURL, nil)
	if err != nil {
		writeHelpdeskMoveError(w, move.TicketID, err)
		return
	}
	if current.ID != move.TicketID || current.ResponderID != helpdeskAgentID ||
		current.CreatedAt.Before(helpdeskCutoff()) || helpdeskStatusColumn(current.Status) < 0 {
		http.Error(w, "This ticket is no longer in the Helpdesk view.", http.StatusConflict)
		return
	}
	if current.Status == move.ToStatus {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if current.Status != move.FromStatus {
		http.Error(w, "The ticket status changed in Freshservice. Try the move again from its current column.", http.StatusConflict)
		return
	}

	statusBody := strings.NewReader(fmt.Sprintf(`{"status":%d}`, move.ToStatus))
	saved, err := requestHelpdeskTicket(ctx, http.MethodPut, ticketURL, statusBody)
	if err != nil {
		writeHelpdeskMoveError(w, move.TicketID, err)
		return
	}
	if saved.ID != move.TicketID || saved.Status != move.ToStatus {
		http.Error(w, "Freshservice did not confirm the requested status.", http.StatusConflict)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

type helpdeskTicketState struct {
	ID          int       `json:"id"`
	Status      int       `json:"status"`
	ResponderID int64     `json:"responder_id"`
	CreatedAt   time.Time `json:"created_at"`
}

type helpdeskAPIError int

func (e helpdeskAPIError) Error() string {
	return fmt.Sprintf("Freshservice returned HTTP %d", e)
}

func requestHelpdeskTicket(ctx context.Context, method, ticketURL string, body io.Reader) (helpdeskTicketState, error) {
	var response struct {
		Ticket helpdeskTicketState `json:"ticket"`
	}
	req, err := http.NewRequestWithContext(ctx, method, ticketURL, body)
	if err != nil {
		return response.Ticket, err
	}
	req.SetBasicAuth(fsAPIKey, "X")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return response.Ticket, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return response.Ticket, helpdeskAPIError(resp.StatusCode)
	}
	err = json.NewDecoder(resp.Body).Decode(&response)
	return response.Ticket, err
}

func writeHelpdeskMoveError(w http.ResponseWriter, ticketID int, err error) {
	log.Printf("Helpdesk status update for ticket %d: %v", ticketID, err)
	var upstream helpdeskAPIError
	if errors.As(err, &upstream) {
		switch int(upstream) {
		case http.StatusNotFound:
			http.Error(w, "This ticket is no longer available in Freshservice.", http.StatusConflict)
			return
		case http.StatusUnauthorized, http.StatusForbidden:
			http.Error(w, "Freshservice denied access to this ticket.", http.StatusForbidden)
			return
		case http.StatusBadRequest, http.StatusUnprocessableEntity:
			http.Error(w, "Freshservice rejected the status change. Check the ticket for required fields or workflow rules.", http.StatusUnprocessableEntity)
			return
		case http.StatusTooManyRequests:
			http.Error(w, "Freshservice is rate limiting requests. Try again in a moment.", http.StatusTooManyRequests)
			return
		}
	}
	http.Error(w, "Could not confirm the status change with Freshservice.", http.StatusBadGateway)
}
