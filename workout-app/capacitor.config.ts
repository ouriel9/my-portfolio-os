import type { CapacitorConfig } from '@capacitor/cli'

const config: CapacitorConfig = {
  appId: 'app.forma.training',
  appName: 'Forma',
  webDir: 'dist',
  android: {
    backgroundColor: '#141210',
  },
  plugins: {
    SplashScreen: {
      launchShowDuration: 600,
      backgroundColor: '#141210',
      showSpinner: false,
      androidScaleType: 'CENTER_CROP',
    },
    LocalNotifications: {
      smallIcon: 'ic_stat_forma',
      iconColor: '#FF6A2B',
    },
  },
}

export default config
