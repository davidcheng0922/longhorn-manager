package api

import (
	"net/http"
	"time"

	"github.com/cockroachdb/errors"

	"github.com/rancher/go-rancher/api"
	"github.com/rancher/go-rancher/client"
)

func (s *Server) ResourceGraphGet(rw http.ResponseWriter, req *http.Request) error {
	apiContext := api.GetApiContext(req)

	graph, err := s.m.GetResourceGraph()
	if err != nil {
		return errors.Wrap(err, "failed to get resource graph")
	}

	apiContext.Write(&ResourceGraph{
		Resource: client.Resource{
			Id:    "resourcegraph",
			Type:  "resourceGraph",
			Links: map[string]string{"self": apiContext.UrlBuilder.Current()},
		},
		Resources:     graph.Resources,
		Relationships: graph.Relationships,
		GeneratedAt:   graph.GeneratedAt.Format(time.RFC3339),
	})
	return nil
}
