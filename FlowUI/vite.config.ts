import { defineConfig } from 'vite';
export default defineConfig({base:'./', server:{proxy:{'/ui/config':{target:'http://localhost:8080',rewrite:()=>'/flow-gateway/ui/config'},'/api':{target:'http://localhost:8080',rewrite:p=>'/flow-gateway'+p}}}});
