import { Box, Container, Typography } from '@mui/material';
import { ArrowUpRight, Boxes, Workflow } from 'lucide-react';
import { devApps } from './core/devApps';
import '@fontsource-variable/inter';

export default function DevLauncher() {
  return (
    <Box
      sx={{
        background: '#f5f7fb',
        minHeight: '100vh',
        fontFamily: 'Inter Variable, sans-serif',
        color: '#14233c',
      }}
    >
      <Box
        sx={{
          bgcolor: '#101e36',
          color: 'white',
          p: 2.5,
          fontWeight: 650,
          display: 'flex',
          gap: 1.5,
          justifyContent: 'center',
          alignItems: 'center',
        }}
      >
        <Workflow color="#86baff" />
        Flow Platform
      </Box>
      <Container maxWidth="md" sx={{ pt: '12vh' }}>
        <Typography
          component="h1"
          sx={{ font: 'inherit', fontWeight: 670, fontSize: 32, letterSpacing: '-.04em' }}
        >
          Local development
        </Typography>
        <Box sx={{ mt: 1, mb: 4, color: '#52637c' }}>
          Choose a workspace. Each opens here and connects to its own backend.
        </Box>
        <Box sx={{ display: 'grid', gridTemplateColumns: { xs: '1fr', sm: '1fr 1fr' }, gap: 2 }}>
          {devApps.map((app) => {
            const gateway = app.application === 'gateway';
            const Icon = gateway ? Boxes : Workflow;
            return (
              <Box
                key={app.application}
                component="a"
                href={app.contextPath + '/ui/'}
                sx={{
                  background: 'white',
                  border: '1px solid #dce3ef',
                  p: 3.5,
                  borderRadius: 2,
                  textDecoration: 'none',
                  color: 'inherit',
                  '&:hover': { borderColor: '#245fe5', boxShadow: '0 4px 14px #245fe511' },
                }}
              >
                <Box sx={{ color: '#245fe5', display: 'flex', justifyContent: 'space-between' }}>
                  <Icon size={28} />
                  <ArrowUpRight size={19} />
                </Box>
                <Box sx={{ fontWeight: 650, fontSize: 21, mt: 3, mb: 1 }}>{app.name}</Box>
                <Box sx={{ color: '#52637c', fontSize: 14, mb: 3 }}>
                  {gateway
                    ? 'Manage connections and inspect delivery.'
                    : 'Model workflows in the BPMN editor.'}
                </Box>
                <code>{app.contextPath}/ui/</code>
              </Box>
            );
          })}
        </Box>
      </Container>
    </Box>
  );
}
