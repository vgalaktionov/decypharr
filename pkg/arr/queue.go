package arr

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
)

type QueueAction string

const (
	QueueActionNone              QueueAction = ""
	QueueActionImport            QueueAction = "import"
	QueueActionBlocklist         QueueAction = "blacklist"
	QueueActionBlocklistResearch QueueAction = "blacklist_research"
)

type QueueResponseScheme struct {
	Page          int           `json:"page"`
	PageSize      int           `json:"pageSize"`
	SortKey       string        `json:"sortKey"`
	SortDirection string        `json:"sortDirection"`
	TotalRecords  int           `json:"totalRecords"`
	Records       []QueueSchema `json:"records"`
}

type QueueSchema struct {
	SeriesId              int    `json:"seriesId"`
	EpisodeId             int    `json:"episodeId"`
	SeasonNumber          int    `json:"seasonNumber"`
	Title                 string `json:"title"`
	Status                string `json:"status"`
	TrackedDownloadStatus string `json:"trackedDownloadStatus"`
	TrackedDownloadState  string `json:"trackedDownloadState"`
	StatusMessages        []struct {
		Title    string   `json:"title"`
		Messages []string `json:"messages"`
	} `json:"statusMessages"`
	// ErrorMessage holds the client's error ("qBittorrent is reporting an
	// error"), which the Arr does not repeat in StatusMessages.
	ErrorMessage                        string `json:"errorMessage"`
	DownloadId                          string `json:"downloadId"`
	Protocol                            string `json:"protocol"`
	DownloadClient                      string `json:"downloadClient"`
	DownloadClientHasPostImportCategory bool   `json:"downloadClientHasPostImportCategory"`
	Indexer                             string `json:"indexer"`
	OutputPath                          string `json:"outputPath"`
	EpisodeHasFile                      bool   `json:"episodeHasFile"`
	Id                                  int    `json:"id"`
}

// catalogMatchers are the predicates for the built-in cleanup rules, keyed by
// config.QueueCleanupRule.ID. text is the lowercased join of a queue item's
// status message titles and messages.
var catalogMatchers = map[string]func(item QueueSchema, text string) bool{
	"failed_download": func(item QueueSchema, _ string) bool {
		return strings.EqualFold(item.Status, "failed")
	},
	"title_mismatch": func(_ QueueSchema, text string) bool {
		return strings.Contains(text, "title mismatch")
	},
	"matched_by_id": func(_ QueueSchema, text string) bool {
		return strings.Contains(text, "matched to") && strings.Contains(text, "by id")
	},
	"unable_to_parse": func(_ QueueSchema, text string) bool {
		return strings.Contains(text, "unable to parse download")
	},
	"no_eligible_files": func(_ QueueSchema, text string) bool {
		return strings.Contains(text, "no files found are eligible")
	},
	"episodes_missing": func(_ QueueSchema, text string) bool {
		return strings.Contains(text, "not imported or missing from the release")
	},
	"file_empty": func(_ QueueSchema, text string) bool {
		return strings.Contains(text, "file is empty")
	},
	"invalid_local_path": func(_ QueueSchema, text string) bool {
		return strings.Contains(text, "is not a valid local path")
	},
	"not_grabbed": func(_ QueueSchema, text string) bool {
		return strings.Contains(text, "not in a category")
	},
}

func (s *Service) Queue(ctx context.Context, name string) ([]QueueSchema, error) {
	instance, err := s.instance(name)
	if err != nil {
		return nil, err
	}

	items := make([]QueueSchema, 0)
	for page := 1; ; page++ {
		query := url.Values{"page": {strconv.Itoa(page)}, "pageSize": {"200"}}
		var response QueueResponseScheme
		resp, err := s.get(ctx, instance, "api/v3/queue?"+query.Encode(), &response)
		if err != nil {
			return items, err
		}
		if err := expectStatus(resp, http.StatusOK); err != nil {
			return items, err
		}

		items = append(items, response.Records...)
		if len(response.Records) == 0 || len(items) >= response.TotalRecords {
			return items, nil
		}
	}
}

// unreadableMarkers are warnings the Arr gives when it could not read a
// download's files: ffprobe timed out or the mount was not back yet. The file
// is often fine, so these are checked again before a blocklist.
var unreadableMarkers = []string{
	"unable to determine if file is a sample",
	"no files found are eligible",
	"unexpected error processing file",
}

const (
	// recheckInterval is how often the Arr is asked to evaluate an unreadable
	// download again.
	recheckInterval = 5 * time.Minute
	// recheckGiveUp is how long a download may stay unreadable before the
	// configured blocklist action runs.
	recheckGiveUp = 30 * time.Minute
)

// maxImportAttempts bounds the "import" action for one download. Sonarr can
// import a season pack it matched by ID and still leave the download in its
// queue as importBlocked, so importing it again every pass replaced the same
// files every 10 seconds (about 5,000 imports in three hours on 2026-12-18).
// The action now runs at most once per recheckInterval, and after
// maxImportAttempts the item is dropped from the queue, kept in the client and
// not blocklisted: its files are imported, or a person has to look anyway.
const maxImportAttempts = 3

type importState struct {
	attempts int
	last     time.Time
}

type importDecision int

const (
	importWait importDecision = iota
	importNow
	importGiveUp
)

type recheckState struct {
	firstSeen time.Time
	lastCheck time.Time
}

type recheckDecision int

const (
	recheckWait recheckDecision = iota
	recheckImported
	recheckBlocklist
)

// CleanupQueue applies the configured cleanup rules to one instance's queue.
func (s *Service) CleanupQueue(ctx context.Context, name string) error {
	items, err := s.Queue(ctx, name)
	if err != nil {
		return err
	}

	rules := config.Get().QueueCleanup.Rules
	var blocklist, blocklistResearch []int
	var manualImports []string
	importItems := make(map[string][]int)
	decisions := make(map[string]recheckDecision)
	for _, item := range items {
		action := resolveQueueAction(item, rules)
		if (action == QueueActionBlocklist || action == QueueActionBlocklistResearch) && isUnreadable(item) {
			// Sonarr lists a season pack once per episode, all sharing one downloadId.
			decision, ok := decisions[item.DownloadId]
			if !ok {
				decision = s.recheckUnreadable(ctx, name, item)
				decisions[item.DownloadId] = decision
			}
			if decision != recheckBlocklist {
				continue
			}
		}
		switch action {
		case QueueActionBlocklist:
			blocklist = append(blocklist, item.Id)
		case QueueActionBlocklistResearch:
			blocklistResearch = append(blocklistResearch, item.Id)
		case QueueActionImport:
			if !slices.Contains(manualImports, item.DownloadId) {
				manualImports = append(manualImports, item.DownloadId)
			}
			importItems[item.DownloadId] = append(importItems[item.DownloadId], item.Id)
		}
		if action == QueueActionBlocklist || action == QueueActionBlocklistResearch {
			s.logger.Info().Str("arr", name).Str("action", string(action)).Str("title", item.Title).
				Str("download_id", item.DownloadId).Str("reason", queueItemText(item)).Msg("Queue cleanup")
		}
	}
	s.pruneRechecks(name, decisions)

	if len(blocklistResearch) > 0 {
		if err := s.removeQueueItems(ctx, name, blocklistResearch, false); err != nil {
			s.logger.Error().Err(err).Str("arr", name).Msg("Queue cleanup: blocklist and research failed")
		}
	}
	if len(blocklist) > 0 {
		if err := s.removeQueueItems(ctx, name, blocklist, true); err != nil {
			s.logger.Error().Err(err).Str("arr", name).Msg("Queue cleanup: blocklist failed")
		}
	}
	var drop []int
	for _, downloadID := range manualImports {
		switch s.decideImport(name, downloadID) {
		case importNow:
			if err := s.ManualImport(ctx, name, downloadID); err != nil {
				s.logger.Error().Err(err).Str("arr", name).Msg("Queue cleanup: manual import failed")
			}
		case importGiveUp:
			drop = append(drop, importItems[downloadID]...)
			s.logger.Info().Str("arr", name).Str("download_id", downloadID).
				Msg("Queue cleanup: still in the queue after repeated imports, dropping it from the queue (kept in the client, not blocklisted)")
		}
	}
	s.pruneImports(name, manualImports)
	if len(drop) > 0 {
		if err := s.removeQueue(ctx, name, drop, false, false, true); err != nil {
			s.logger.Error().Err(err).Str("arr", name).Msg("Queue cleanup: dropping looping imports failed")
		}
	}
	return nil
}

// decideImport rate-limits the import action for one download.
func (s *Service) decideImport(name, downloadID string) importDecision {
	key := name + "/" + downloadID
	now := s.now()
	s.recheckMu.Lock()
	defer s.recheckMu.Unlock()
	state, ok := s.imports[key]
	if !ok {
		s.imports[key] = &importState{attempts: 1, last: now}
		return importNow
	}
	if now.Sub(state.last) < recheckInterval {
		return importWait
	}
	if state.attempts >= maxImportAttempts {
		delete(s.imports, key)
		return importGiveUp
	}
	state.attempts++
	state.last = now
	return importNow
}

// pruneImports forgets downloads that no longer ask for an import.
func (s *Service) pruneImports(name string, current []string) {
	prefix := name + "/"
	s.recheckMu.Lock()
	defer s.recheckMu.Unlock()
	for key := range s.imports {
		if strings.HasPrefix(key, prefix) && !slices.Contains(current, strings.TrimPrefix(key, prefix)) {
			delete(s.imports, key)
		}
	}
}

func isUnreadable(item QueueSchema) bool {
	text := strings.ToLower(queueItemText(item))
	for _, marker := range unreadableMarkers {
		if strings.Contains(text, marker) {
			return true
		}
	}
	return false
}

// recheckUnreadable decides what to do with a download the Arr could not
// read. Every recheckInterval it asks the Arr to evaluate the files again;
// when they now pass without rejections, they are imported. Only a download
// that stays unreadable for recheckGiveUp is blocklisted.
func (s *Service) recheckUnreadable(ctx context.Context, name string, item QueueSchema) recheckDecision {
	key := name + "/" + item.DownloadId
	now := s.now()

	s.recheckMu.Lock()
	state, ok := s.rechecks[key]
	if !ok {
		state = &recheckState{firstSeen: now}
		s.rechecks[key] = state
	}
	if now.Sub(state.firstSeen) >= recheckGiveUp {
		delete(s.rechecks, key)
		s.recheckMu.Unlock()
		return recheckBlocklist
	}
	if !state.lastCheck.IsZero() && now.Sub(state.lastCheck) < recheckInterval {
		s.recheckMu.Unlock()
		return recheckWait
	}
	state.lastCheck = now
	s.recheckMu.Unlock()

	instance, err := s.instance(name)
	if err != nil {
		return recheckWait
	}
	candidates, err := s.manualImportCandidates(ctx, instance, item.DownloadId)
	if err != nil || len(candidates) == 0 {
		return recheckWait
	}
	for _, candidate := range candidates {
		// The lookup does not open the files: a symlink whose target is gone
		// from the mount passes it and then fails the import.
		if len(candidate.Rejections) > 0 || !fileReadable(candidate.Path, fileCheckTimeout) {
			return recheckWait
		}
	}
	// The download stays tracked: if the import fails after all, it is tried
	// again after recheckInterval and blocklisted after recheckGiveUp. When it
	// succeeds, the item leaves the queue and pruneRechecks forgets it.
	if err := s.importCandidates(ctx, instance, item.DownloadId, candidates); err != nil {
		s.logger.Error().Err(err).Str("arr", name).Str("title", item.Title).Msg("Queue cleanup: import after recheck failed")
		return recheckWait
	}
	s.logger.Info().Str("arr", name).Str("title", item.Title).Str("download_id", item.DownloadId).
		Msg("Queue cleanup: files read fine on recheck, asked the arr to import them")
	return recheckImported
}

// fileCheckTimeout bounds the stat of a file on the debrid mount, which can
// hang when the mount does.
const fileCheckTimeout = 10 * time.Second

// fileReadable reports whether path (usually a symlink into the debrid mount)
// resolves to a non-empty file within timeout.
func fileReadable(path string, timeout time.Duration) bool {
	if path == "" {
		return false
	}
	done := make(chan bool, 1)
	go func() {
		info, err := os.Stat(path)
		done <- err == nil && info.Mode().IsRegular() && info.Size() > 0
	}()
	select {
	case ok := <-done:
		return ok
	case <-time.After(timeout):
		return false
	}
}

// pruneRechecks forgets downloads that are no longer unreadable in the queue.
func (s *Service) pruneRechecks(name string, current map[string]recheckDecision) {
	prefix := name + "/"
	s.recheckMu.Lock()
	defer s.recheckMu.Unlock()
	for key := range s.rechecks {
		if strings.HasPrefix(key, prefix) {
			if _, ok := current[strings.TrimPrefix(key, prefix)]; !ok {
				delete(s.rechecks, key)
			}
		}
	}
}

func queueItemText(item QueueSchema) string {
	var builder strings.Builder
	if item.ErrorMessage != "" {
		builder.WriteString(item.ErrorMessage)
		builder.WriteByte(' ')
	}
	for _, message := range item.StatusMessages {
		builder.WriteString(message.Title)
		builder.WriteByte(' ')
		builder.WriteString(strings.Join(message.Messages, " "))
		builder.WriteByte(' ')
	}
	return strings.TrimSpace(builder.String())
}

// resolveQueueAction picks what to do with one queue item. Only failed items
// and those flagged warning or error are considered, and the first matching
// rule wins.
func resolveQueueAction(item QueueSchema, rules []config.QueueCleanupRule) QueueAction {
	status := strings.ToLower(item.TrackedDownloadStatus)
	// A client error leaves trackedDownloadStatus "ok" with only errorMessage set.
	if !strings.EqualFold(item.Status, "failed") && status != "warning" && status != "error" && item.ErrorMessage == "" {
		return QueueActionNone
	}

	text := strings.ToLower(queueItemText(item))

	for _, rule := range rules {
		matched := false
		if rule.ID != "" {
			if match, ok := catalogMatchers[rule.ID]; ok {
				matched = match(item, text)
			}
		} else if needle := strings.ToLower(strings.TrimSpace(rule.Match)); needle != "" {
			matched = strings.Contains(text, needle)
		}
		if !matched {
			continue
		}
		switch QueueAction(rule.Action) {
		case QueueActionImport, QueueActionBlocklist, QueueActionBlocklistResearch:
			return QueueAction(rule.Action)
		default:
			return QueueActionNone
		}
	}
	return QueueActionNone
}

// removeQueueItems blocklists and removes queue items. skipRedownload keeps the
// Arr from searching for a replacement.
func (s *Service) removeQueueItems(ctx context.Context, name string, ids []int, skipRedownload bool) error {
	return s.removeQueue(ctx, name, ids, true, true, skipRedownload)
}

// removeQueue removes queue items, optionally from the client and blocklisted.
func (s *Service) removeQueue(ctx context.Context, name string, ids []int, removeFromClient, blocklist, skipRedownload bool) error {
	instance, err := s.instance(name)
	if err != nil {
		return err
	}
	query := url.Values{
		"removeFromClient": {strconv.FormatBool(removeFromClient)},
		"blocklist":        {strconv.FormatBool(blocklist)},
		"skipRedownload":   {strconv.FormatBool(skipRedownload)},
		"changeCategory":   {"false"},
	}
	payload := struct {
		Ids []int `json:"ids"`
	}{Ids: ids}

	resp, err := s.mutate(ctx, instance, http.MethodDelete, "api/v3/queue/bulk?"+query.Encode(), payload, nil)
	if err != nil {
		return fmt.Errorf("remove queue items: %w", err)
	}
	if err := expectSuccess(resp); err != nil {
		return fmt.Errorf("remove queue items: %w", err)
	}
	return nil
}
