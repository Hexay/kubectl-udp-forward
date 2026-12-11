//go:build !linux

package batch

type sysSender struct{}

func (sysSender) send(s *Sender) error {
	var first error
	for _, p := range s.queued {
		if err := s.sendOne(p); err != nil && first == nil {
			first = err
		}
	}
	return first
}
