package snapshot

type Exported struct {
	ID       string
	StartLSN string
}

func NewExported(id string, startLSN string) Exported {
	return Exported{ID: id, StartLSN: startLSN}
}

func (snapshot Exported) IsZero() bool {
	return snapshot.ID == "" && snapshot.StartLSN == ""
}
